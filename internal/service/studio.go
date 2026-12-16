package service

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"flowmusic2api/internal/config"
	"flowmusic2api/internal/domain"
	"flowmusic2api/internal/storage"
	"flowmusic2api/internal/store"

	"golang.org/x/sync/singleflight"
)

// RegionEdit defines a [start_s, end_s] time span for Lyria 4 inpainting or extension.
type RegionEdit struct {
	StartS float64 `json:"start_s"`
	EndS   float64 `json:"end_s"`
}

// StudioGenerateRequest captures both direct tool-call and chat/mono generation options.
type StudioGenerateRequest struct {
	Prompt           string       `json:"prompt"`
	Model            string       `json:"model"`
	Mode             string       `json:"mode"`     // "chat" (default) or "direct" (tool-call)
	Protocol         string       `json:"protocol"` // "classic" (default) or "mono"
	Title            string       `json:"title,omitempty"`
	Lyrics           string       `json:"lyrics,omitempty"`
	BPM              int          `json:"bpm,omitempty"`
	DurationSeconds  int          `json:"duration_seconds,omitempty"`
	Instrumental     bool         `json:"instrumental,omitempty"`
	Seed             *int64       `json:"seed,omitempty"`
	PromptStrength   *float64     `json:"prompt_strength,omitempty"`
	ImageID          string       `json:"image_id,omitempty"`
	ReferenceClipIDs []string     `json:"reference_clip_ids,omitempty"`
	RegionEdits      []RegionEdit `json:"region_edits,omitempty"`
	Instruction      string       `json:"instruction,omitempty"`
}

// StudioEditRequest configures Extend / Inpaint-Replace / Cover edits on an existing clip.
type StudioEditRequest struct {
	ReferenceClipID string       `json:"reference_clip_id"`
	EditMode        string       `json:"edit_mode"` // "extend" | "replace" | "cover"
	Prompt          string       `json:"prompt"`
	Model           string       `json:"model,omitempty"`
	Protocol        string       `json:"protocol,omitempty"` // "classic" | "mono"
	Title           string       `json:"title,omitempty"`
	Lyrics          string       `json:"lyrics,omitempty"`
	RegionEdits     []RegionEdit `json:"region_edits,omitempty"`
	ExtendFromS     *float64     `json:"extend_from_s,omitempty"`
	ExtendS         float64      `json:"extend_s,omitempty"`
	ClipDurationS   float64      `json:"clip_duration_s,omitempty"`
	PromptStrength  *float64     `json:"prompt_strength,omitempty"`
	Seed            *int64       `json:"seed,omitempty"`
	Instruction     string       `json:"instruction,omitempty"`
}

// StemOutput represents one separated audio stem (vocals, drums, bass, instrumental, etc.).
type StemOutput struct {
	Name        string `json:"name"`
	URL         string `json:"url,omitempty"`
	ContentType string `json:"content_type"`
	Size        int64  `json:"size"`
	Base64      string `json:"base64,omitempty"`
}

// StudioVideoRequest configures Veo 3.1 Fast video generation.
type StudioVideoRequest struct {
	ImageID string `json:"image_id,omitempty"`
	Prompt  string `json:"prompt"`
	Wait    bool   `json:"wait"`
}

type cachedUpstreamModels struct {
	models    []UpstreamModelInfo
	expiresAt int64
}

// StudioService orchestrates all extended FlowMusic studio capabilities with
// lock-free caching, tier-aware leasing, 429 cooldown handling, and parallel caching.
type StudioService struct {
	cfg        config.Config
	db         *store.Store
	accounts   *AccountService
	client     *FlowMusicClient
	cache      *storage.Cache
	generation *GenerationService

	upstreamModelsCache atomic.Pointer[cachedUpstreamModels]
	upstreamModelsSF    singleflight.Group
}

func NewStudioService(
	cfg config.Config,
	db *store.Store,
	accounts *AccountService,
	client *FlowMusicClient,
	cache *storage.Cache,
	generation *GenerationService,
) *StudioService {
	return &StudioService{
		cfg:        cfg,
		db:         db,
		accounts:   accounts,
		client:     client,
		cache:      cache,
		generation: generation,
	}
}

// withLeasedAccount executes fn against a leased FlowMusic account with automatic
// 429 cooldown failover and 401/403 fallback across accounts.
func (s *StudioService) withLeasedAccount(ctx context.Context, leaseTTL time.Duration, fn func(account *domain.Account, release func()) error) error {
	excluded := map[int64]struct{}{}
	var lastErr error
	for {
		account, release, err := s.accounts.AcquireLeaseExcluding(ctx, excluded, leaseTTL)
		if err != nil {
			if lastErr != nil {
				return lastErr
			}
			return err
		}
		var once sync.Once
		safeRelease := func() { once.Do(release) }
		err = fn(account, safeRelease)
		safeRelease()
		if err == nil {
			return nil
		}
		if retryAfter, limited := isRateLimitFailure(err); limited {
			s.accounts.MarkAccountCooldown(account.ID, retryAfter)
			excluded[account.ID] = struct{}{}
			lastErr = err
			continue
		}
		if isAuthFailure(err) {
			excluded[account.ID] = struct{}{}
			lastErr = err
			continue
		}
		return err
	}
}

// GenerateMusic handles both Direct Tool-Call generation, Mono protocol chat,
// and standard Classic chat generation.
func (s *StudioService) GenerateMusic(ctx context.Context, req StudioGenerateRequest, onProgress ProgressFunc) (GenerationOutput, error) {
	mode := strings.ToLower(strings.TrimSpace(req.Mode))
	protocol := strings.ToLower(strings.TrimSpace(req.Protocol))
	if req.Model == "" {
		req.Model = domain.DefaultGenerationModelID
	}
	if mode == "" || mode == "chat" {
		if protocol == "mono" {
			return s.generateMonoChat(ctx, req, onProgress)
		}
		if len(req.ReferenceClipIDs) == 0 && len(req.RegionEdits) == 0 && req.BPM == 0 && req.DurationSeconds == 0 && !req.Instrumental && req.Seed == nil && req.PromptStrength == nil && req.ImageID == "" && strings.TrimSpace(req.Title) == "" && strings.TrimSpace(req.Lyrics) == "" {
			return s.generation.GenerateWithProgress(ctx, req.Prompt, req.Model, onProgress)
		}
		// Rich structured fields supplied -> run direct tool-call pipeline automatically!
		mode = "direct"
	}
	if mode == "direct" || mode == "tool-call" || mode == "tool_call" {
		return s.generateDirectToolCall(ctx, req, protocol == "mono", onProgress)
	}
	return s.generation.GenerateWithProgress(ctx, req.Prompt, req.Model, onProgress)
}

// EditMusic runs Extend / Replace (Inpaint) / Cover via Lyria 4 two-step direct tool calls.
func (s *StudioService) EditMusic(ctx context.Context, req StudioEditRequest, onProgress ProgressFunc) (GenerationOutput, error) {
	clipID := strings.TrimSpace(req.ReferenceClipID)
	if clipID == "" {
		return GenerationOutput{}, fmt.Errorf("reference_clip_id is required")
	}
	editMode := strings.ToLower(strings.TrimSpace(req.EditMode))
	if editMode == "" {
		editMode = "cover"
	}
	model := strings.TrimSpace(req.Model)
	if model == "" {
		model = "lyria-4"
	}
	genReq := StudioGenerateRequest{
		Prompt:           req.Prompt,
		Model:            model,
		Mode:             "direct",
		Protocol:         req.Protocol,
		Title:            req.Title,
		Lyrics:           req.Lyrics,
		ReferenceClipIDs: []string{clipID},
		Seed:             req.Seed,
		Instruction:      req.Instruction,
	}
	switch editMode {
	case "replace", "inpaint":
		if len(req.RegionEdits) == 0 {
			return GenerationOutput{}, fmt.Errorf("region_edits [{start_s, end_s}] is required for replace/inpaint edit")
		}
		genReq.RegionEdits = req.RegionEdits
		strength := 1.0
		if req.PromptStrength != nil {
			strength = *req.PromptStrength
		}
		genReq.PromptStrength = &strength
	case "extend":
		extendS := req.ExtendS
		if extendS <= 0 {
			extendS = 30
		}
		startS := 0.0
		if req.ExtendFromS != nil {
			startS = *req.ExtendFromS
		} else if req.ClipDurationS > 2 {
			startS = req.ClipDurationS - 2
		}
		genReq.RegionEdits = []RegionEdit{{StartS: startS, EndS: startS + extendS}}
		strength := 1.0
		if req.PromptStrength != nil {
			strength = *req.PromptStrength
		}
		genReq.PromptStrength = &strength
	case "cover", "remix":
		strength := 0.5
		if req.PromptStrength != nil {
			strength = *req.PromptStrength
		}
		if strength < 0.01 {
			strength = 0.01
		}
		genReq.PromptStrength = &strength
	default:
		return GenerationOutput{}, fmt.Errorf("unsupported edit_mode %q (allowed: extend, replace, cover)", req.EditMode)
	}
	return s.generateDirectToolCall(ctx, genReq, strings.EqualFold(req.Protocol, "mono"), onProgress)
}

func buildDirectUserIntent(req StudioGenerateRequest) string {
	parts := []string{}
	if p := strings.TrimSpace(req.Prompt); p != "" {
		parts = append(parts, p)
	}
	if req.BPM > 0 {
		parts = append(parts, fmt.Sprintf("%d bpm", req.BPM))
	}
	if req.DurationSeconds > 0 {
		mins := req.DurationSeconds / 60
		secs := req.DurationSeconds % 60
		parts = append(parts, fmt.Sprintf("length %d:%02d", mins, secs))
	}
	if req.Instrumental {
		parts = append(parts, "instrumental, no vocals")
	}
	if len(parts) == 0 {
		return "uplifting studio instrumental"
	}
	return strings.Join(parts, ", ")
}

func (s *StudioService) generateDirectToolCall(ctx context.Context, req StudioGenerateRequest, mono bool, onProgress ProgressFunc) (GenerationOutput, error) {
	var emitMu sync.Mutex
	emit := func(stage, message string, progress int) {
		if onProgress == nil || strings.TrimSpace(message) == "" {
			return
		}
		emitMu.Lock()
		onProgress(GenerationProgress{Stage: stage, Message: message, Progress: progress})
		emitMu.Unlock()
	}
	runtime := s.generation.effectiveGenerationRuntimeConfig(ctx)
	if runtime.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, runtime.Timeout)
		defer cancel()
	}
	emit("started", "直调模式（Tool-Call）音乐生成已启动", 0)
	modelSpec := flowModelSpec(req.Model)
	isLyria4 := strings.EqualFold(modelSpec.SelectedModel, "Lyria 4")

	var output GenerationOutput
	var rawClips []ClipResult
	err := s.withLeasedAccount(ctx, runtime.Timeout, func(account *domain.Account, release func()) error {
		output = GenerationOutput{AccountID: account.ID}
		var activeConvID string
		stopIfCanceled := func(err error) {
			if (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) && activeConvID != "" {
				accCopy := *account
				cid := activeConvID
				go func() {
					stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					defer cancel()
					_ = s.client.StopConversation(stopCtx, accCopy, cid, mono)
				}()
			}
		}

		userIntent := buildDirectUserIntent(req)
		if isLyria4 {
			// Step 1: lyria__write_song_plan
			emit("planning", "直调 lyria__write_song_plan 生成歌曲方案...", 15)
			refIDs := req.ReferenceClipIDs
			if refIDs == nil {
				refIDs = []string{}
			}
			regions := make([]map[string]any, 0, len(req.RegionEdits))
			for _, r := range req.RegionEdits {
				regions = append(regions, map[string]any{"start_s": r.StartS, "end_s": r.EndS})
			}
			planArgs := map[string]any{
				"user_intent":        userIntent,
				"reference_clip_ids": refIDs,
				"region_edits":       regions,
			}
			if strings.TrimSpace(req.Lyrics) != "" {
				planArgs["lyrics"] = strings.TrimSpace(req.Lyrics)
			}
			if strings.TrimSpace(req.Title) != "" {
				planArgs["title"] = strings.TrimSpace(req.Title)
			}
			convID, planJobID, err := s.client.SendToolCall(ctx, *account, "", "lyria__write_song_plan", planArgs, req.Model, mono)
			if err != nil {
				stopIfCanceled(err)
				return err
			}
			activeConvID = convID
			planRes, err := s.client.StreamToolCallResult(ctx, *account, planJobID, func(ev ConversationStreamEvent) {
				for _, m := range ev.ProgressMessages() {
					emit("planning", m, 25)
				}
			})
			if err != nil {
				stopIfCanceled(err)
				return err
			}
			if planRes.ConversationID != "" {
				activeConvID = planRes.ConversationID
			}
			if planRes.SongPlanID == "" {
				return fmt.Errorf("lyria__write_song_plan did not return song_plan_id")
			}
			emit("generating", fmt.Sprintf("歌曲方案就绪 (%s)，直调 lyria__generate_song...", planRes.SongPlanID), 35)

			// Step 2: lyria__generate_song
			strength := 1.0
			if req.PromptStrength != nil {
				strength = *req.PromptStrength
			}
			genArgs := map[string]any{
				"song_plan_id":    planRes.SongPlanID,
				"prompt_strength": strength,
			}
			if req.Seed != nil {
				genArgs["seed"] = *req.Seed
			}
			if strings.TrimSpace(req.Instruction) != "" {
				genArgs["instruction"] = strings.TrimSpace(req.Instruction)
			}
			if strings.TrimSpace(req.ImageID) != "" {
				genArgs["image_id"] = strings.TrimSpace(req.ImageID)
			}
			convID2, genJobID, err := s.client.SendToolCall(ctx, *account, activeConvID, "lyria__generate_song", genArgs, req.Model, mono)
			if err != nil {
				stopIfCanceled(err)
				return err
			}
			if convID2 != "" {
				activeConvID = convID2
			}
			output.JobID = genJobID
			genRes, err := s.client.StreamToolCallResult(ctx, *account, genJobID, func(ev ConversationStreamEvent) {
				for _, m := range ev.ProgressMessages() {
					emit("upstream_stream", m, 45)
				}
			})
			if err != nil {
				stopIfCanceled(err)
				return err
			}
			output.RawEvents = append(planRes.RawEvents, genRes.RawEvents...)
			output.OperationIDs = uniqueStrings(append(planRes.OperationIDs, genRes.OperationIDs...))
			output.ClipIDs = uniqueStrings(append(planRes.ClipIDs, genRes.ClipIDs...))
		} else {
			// Classic Lyria 3.5 direct tool call: optional lyrics__register -> audio__create_song
			var lyricsID string
			if strings.TrimSpace(req.Lyrics) != "" {
				emit("planning", "直调 lyrics__register 注册自定义歌词...", 15)
				convID, lyrJobID, err := s.client.SendToolCall(ctx, *account, "", "lyrics__register", map[string]any{
					"lyrics": strings.TrimSpace(req.Lyrics),
				}, req.Model, mono)
				if err != nil {
					stopIfCanceled(err)
					return err
				}
				activeConvID = convID
				lyrRes, err := s.client.StreamToolCallResult(ctx, *account, lyrJobID, nil)
				if err != nil {
					stopIfCanceled(err)
					return err
				}
				if lyrRes.ConversationID != "" {
					activeConvID = lyrRes.ConversationID
				}
				lyricsID = lyrRes.LyricsID
			}
			emit("generating", "直调 audio__create_song 生成歌曲...", 30)
			songArgs := map[string]any{
				"sound_prompt": userIntent,
			}
			if lyricsID != "" {
				songArgs["lyrics_id"] = lyricsID
			}
			if strings.TrimSpace(req.Title) != "" {
				songArgs["title"] = strings.TrimSpace(req.Title)
			}
			if req.Seed != nil {
				songArgs["seed"] = *req.Seed
			}
			convID2, genJobID, err := s.client.SendToolCall(ctx, *account, activeConvID, "audio__create_song", songArgs, req.Model, mono)
			if err != nil {
				stopIfCanceled(err)
				return err
			}
			if convID2 != "" {
				activeConvID = convID2
			}
			output.JobID = genJobID
			genRes, err := s.client.StreamToolCallResult(ctx, *account, genJobID, func(ev ConversationStreamEvent) {
				for _, m := range ev.ProgressMessages() {
					emit("upstream_stream", m, 45)
				}
			})
			if err != nil {
				stopIfCanceled(err)
				return err
			}
			output.RawEvents = genRes.RawEvents
			output.OperationIDs = genRes.OperationIDs
			output.ClipIDs = genRes.ClipIDs
		}

		if len(output.ClipIDs) == 0 && len(output.OperationIDs) > 0 {
			emit("polling", "按 operation_id 轮询歌曲生成状态...", 55)
			clipIDs, err := s.client.PollClipsWithProgress(ctx, *account, output.OperationIDs, time.Now().Add(runtime.PollTimeout), func(st ClipPollStatus) {
				emit("polling", st.ProgressMessage(), 60)
			})
			if err != nil {
				stopIfCanceled(err)
				return err
			}
			output.ClipIDs = clipIDs
		}
		if len(output.ClipIDs) == 0 {
			return fmt.Errorf("direct tool-call completed without clip_ids")
		}
		emit("clips_loading", "获取歌曲素材信息...", 70)
		clips, err := s.client.GetClips(ctx, *account, output.ClipIDs)
		if err != nil {
			return err
		}
		// Release account slot BEFORE media caching!
		release()
		rawClips = clips
		_ = s.db.RecordAccountGenerationResult(context.Background(), account.ID, "music", true)
		return nil
	})
	if err != nil {
		return output, err
	}
	builtClips, err := s.generation.buildClipOutputsParallel(ctx, rawClips, runtime.MaxAttempts, emit)
	if err != nil {
		return output, err
	}
	output.Clips = builtClips
	emit("completed", "直调音乐生成完成", 100)
	return output, nil
}

func (s *StudioService) generateMonoChat(ctx context.Context, req StudioGenerateRequest, onProgress ProgressFunc) (GenerationOutput, error) {
	var emitMu sync.Mutex
	emit := func(stage, message string, progress int) {
		if onProgress == nil || strings.TrimSpace(message) == "" {
			return
		}
		emitMu.Lock()
		onProgress(GenerationProgress{Stage: stage, Message: message, Progress: progress})
		emitMu.Unlock()
	}
	runtime := s.generation.effectiveGenerationRuntimeConfig(ctx)
	if runtime.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, runtime.Timeout)
		defer cancel()
	}
	emit("started", "Mono 协议音乐生成任务已启动", 0)
	var output GenerationOutput
	var rawClips []ClipResult
	err := s.withLeasedAccount(ctx, runtime.Timeout, func(account *domain.Account, release func()) error {
		output = GenerationOutput{AccountID: account.ID}
		emit("conversation_starting", "提交 Mono 会话请求...", 10)
		startRes, err := s.client.StartMonoConversation(ctx, *account, "", req.Prompt, req.Model)
		if err != nil {
			return err
		}
		convID := startRes.ConversationID
		output.JobID = firstNonEmpty(startRes.JobID, convID)
		emit("streaming", "连接 Mono 持久类型化 SSE 流...", 25)
		streamRes, err := s.client.StreamMonoConversation(ctx, *account, convID, func(stage, msg string) {
			emit(stage, msg, 40)
		})
		if err != nil {
			if (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) && convID != "" {
				accCopy := *account
				go func() {
					stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					defer cancel()
					_ = s.client.StopConversation(stopCtx, accCopy, convID, true)
				}()
			}
			return err
		}
		output.RawEvents = streamRes.RawEvents
		output.OperationIDs = uniqueStrings(append(startRes.OperationIDs, streamRes.OperationIDs...))
		output.ClipIDs = uniqueStrings(append(startRes.ClipIDs, streamRes.ClipIDs...))
		if len(output.ClipIDs) == 0 && len(output.OperationIDs) > 0 {
			emit("polling", "轮询 Mono 异步生歌状态...", 55)
			clipIDs, err := s.client.PollClipsWithProgress(ctx, *account, output.OperationIDs, time.Now().Add(runtime.PollTimeout), func(st ClipPollStatus) {
				emit("polling", st.ProgressMessage(), 60)
			})
			if err != nil {
				return err
			}
			output.ClipIDs = clipIDs
		}
		if len(output.ClipIDs) == 0 {
			return fmt.Errorf("mono conversation returned no clip_ids")
		}
		emit("clips_loading", "获取歌曲素材信息...", 70)
		clips, err := s.client.GetClips(ctx, *account, output.ClipIDs)
		if err != nil {
			return err
		}
		release()
		rawClips = clips
		_ = s.db.RecordAccountGenerationResult(context.Background(), account.ID, "music", true)
		return nil
	})
	if err != nil {
		return output, err
	}
	builtClips, err := s.generation.buildClipOutputsParallel(ctx, rawClips, runtime.MaxAttempts, emit)
	if err != nil {
		return output, err
	}
	output.Clips = builtClips
	emit("completed", "Mono 音乐生成完成", 100)
	return output, nil
}

// SplitStems fetches separated stems for a clip, decodes Base64 M4A audio in parallel,
// and caches each stem into local/S3 storage so browsers can play/download directly.
func (s *StudioService) SplitStems(ctx context.Context, clipID string, includeBase64 bool) ([]StemOutput, error) {
	var rawStems map[string]string
	err := s.withLeasedAccount(ctx, 2*time.Minute, func(account *domain.Account, release func()) error {
		stems, err := s.client.GetClipStems(ctx, *account, clipID)
		if err != nil {
			return err
		}
		release()
		rawStems = stems
		return nil
	})
	if err != nil {
		return nil, err
	}
	if len(rawStems) == 0 {
		return []StemOutput{}, nil
	}
	names := make([]string, 0, len(rawStems))
	for name := range rawStems {
		names = append(names, name)
	}
	sort.Strings(names)

	out := make([]StemOutput, len(names))
	var wg sync.WaitGroup
	for i, name := range names {
		b64 := rawStems[name]
		wg.Add(1)
		go func(idx int, stemName, encoded string) {
			defer wg.Done()
			decoded, err := base64.StdEncoding.DecodeString(strings.TrimSpace(encoded))
			if err != nil {
				decoded, err = base64.RawStdEncoding.DecodeString(strings.TrimSpace(encoded))
			}
			item := StemOutput{
				Name:        stemName,
				ContentType: "audio/mp4",
			}
			if err == nil && len(decoded) > 0 {
				item.Size = int64(len(decoded))
				if s.cache != nil {
					if ref, cacheErr := s.cache.CacheBytes(ctx, fmt.Sprintf("stem-%s-%s", clipID, stemName), ".m4a", "audio/mp4", decoded); cacheErr == nil {
						item.URL = ref.URL
					}
				}
			}
			if includeBase64 || item.URL == "" {
				item.Base64 = encoded
			}
			out[idx] = item
		}(i, name, b64)
	}
	wg.Wait()
	return out, nil
}

// DownloadClipAudio opens a proxied upstream audio download stream.
// The returned cleanup function MUST be called after copying the body.
func (s *StudioService) DownloadClipAudio(ctx context.Context, clipID, format string) (*http.Response, func(), error) {
	excluded := map[int64]struct{}{}
	var lastErr error
	for {
		account, release, err := s.accounts.AcquireLeaseExcluding(ctx, excluded, 5*time.Minute)
		if err != nil {
			if lastErr != nil {
				return nil, func() {}, lastErr
			}
			return nil, func() {}, err
		}
		resp, err := s.client.DownloadClipAudio(ctx, *account, clipID, format)
		if err == nil {
			var once sync.Once
			cleanup := func() {
				once.Do(func() {
					_ = resp.Body.Close()
					release()
				})
			}
			return resp, cleanup, nil
		}
		release()
		if retryAfter, limited := isRateLimitFailure(err); limited {
			s.accounts.MarkAccountCooldown(account.ID, retryAfter)
			excluded[account.ID] = struct{}{}
			lastErr = err
			continue
		}
		if isAuthFailure(err) {
			excluded[account.ID] = struct{}{}
			lastErr = err
			continue
		}
		return nil, func() {}, err
	}
}

func (s *StudioService) BatchDownloadClips(ctx context.Context, clipIDs []string, format string) (map[string]any, error) {
	var out map[string]any
	err := s.withLeasedAccount(ctx, 2*time.Minute, func(account *domain.Account, _ func()) error {
		var err error
		out, err = s.client.BatchDownloadClips(ctx, *account, clipIDs, format)
		return err
	})
	return out, err
}

// UploadAudioAndConfirm uploads reference audio, polls FlowMusic's copyright/vocal
// safety check until complete, and confirms the upload when allowed.
func (s *StudioService) UploadAudioAndConfirm(ctx context.Context, filename, fileType string, data []byte, model string) (AudioUploadResult, error) {
	var out AudioUploadResult
	modelSpec := flowModelSpec(model)
	err := s.withLeasedAccount(ctx, 5*time.Minute, func(account *domain.Account, _ func()) error {
		up, err := s.client.UploadAudio(ctx, *account, filename, fileType, bytes.NewReader(data), modelSpec.SelectedModel)
		if err != nil {
			return err
		}
		if up.ClipID == "" {
			return fmt.Errorf("upload-audio returned empty clip_id")
		}
		deadline := time.Now().Add(3 * time.Minute)
		timer := time.NewTimer(0)
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		defer timer.Stop()

		check := up
		for time.Now().Before(deadline) {
			st, err := s.client.GetUploadCheckStatus(ctx, *account, up.ClipID, up.OperationID)
			if err == nil {
				check = st
				if !strings.EqualFold(st.Status, "pending") && st.Status != "" {
					break
				}
			}
			timer.Reset(1500 * time.Millisecond)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-timer.C:
			}
		}
		if check.Decision != "" && !strings.EqualFold(check.Decision, "allowed") {
			out = check
			return fmt.Errorf("audio upload rejected by safety check (decision=%s, reason=%s)", check.Decision, check.Reason)
		}
		confirmed, err := s.client.ConfirmAudioUpload(ctx, *account, up.ClipID, up.OperationID)
		if err != nil {
			return err
		}
		confirmed.HasVocals = check.HasVocals
		confirmed.HasCIDMatch = check.HasCIDMatch
		confirmed.HasMinorVocals = check.HasMinorVocals
		out = confirmed
		return nil
	})
	return out, err
}

func (s *StudioService) RemoveVocals(ctx context.Context, clipID string, opts map[string]any) (map[string]any, error) {
	var out map[string]any
	err := s.withLeasedAccount(ctx, 2*time.Minute, func(account *domain.Account, _ func()) error {
		var err error
		out, err = s.client.RemoveVocals(ctx, *account, clipID, opts)
		return err
	})
	return out, err
}

func (s *StudioService) GetClipTranscription(ctx context.Context, clipID string) (map[string]any, error) {
	var out map[string]any
	err := s.withLeasedAccount(ctx, time.Minute, func(account *domain.Account, _ func()) error {
		var err error
		out, err = s.client.GetClipTranscriptionStatus(ctx, *account, clipID)
		return err
	})
	return out, err
}

func (s *StudioService) GenerateCoverImage(ctx context.Context, prompt string) (CoverImageResult, error) {
	var out CoverImageResult
	err := s.withLeasedAccount(ctx, 2*time.Minute, func(account *domain.Account, release func()) error {
		res, err := s.client.GenerateCoverImage(ctx, *account, prompt, "clip")
		if err != nil {
			return err
		}
		release()
		out = res
		return nil
	})
	if err != nil {
		return out, err
	}
	if out.ImageURL != "" && s.cache != nil {
		if ref, err := s.cache.CacheURL(ctx, out.ImageURL); err == nil && ref.URL != "" {
			out.ImageURL = ref.URL
		}
	}
	return out, nil
}

func (s *StudioService) GenerateVideo(ctx context.Context, req StudioVideoRequest) (VideoJobStatus, error) {
	var out VideoJobStatus
	err := s.withLeasedAccount(ctx, 5*time.Minute, func(account *domain.Account, release func()) error {
		jobID, err := s.client.GenerateVideo(ctx, *account, req.ImageID, req.Prompt)
		if err != nil {
			return err
		}
		out = VideoJobStatus{JobID: jobID, Status: "generating"}
		if !req.Wait {
			return nil
		}
		deadline := time.Now().Add(4 * time.Minute)
		timer := time.NewTimer(0)
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		defer timer.Stop()
		for time.Now().Before(deadline) {
			st, err := s.client.GetVideoStatus(ctx, *account, jobID)
			if err == nil {
				out = st
				if strings.EqualFold(st.Status, "complete") || strings.EqualFold(st.Status, "failed") || strings.EqualFold(st.Status, "error") {
					break
				}
			}
			timer.Reset(2 * time.Second)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-timer.C:
			}
		}
		release()
		return nil
	})
	if err != nil {
		return out, err
	}
	if out.VideoURL != "" && s.cache != nil {
		if ref, err := s.cache.CacheURL(ctx, out.VideoURL); err == nil && ref.URL != "" {
			out.VideoURL = ref.URL
		}
	}
	return out, nil
}

func (s *StudioService) GenerateClipVideo(ctx context.Context, clipID string, opts map[string]any, wait bool) (VideoJobStatus, error) {
	var out VideoJobStatus
	err := s.withLeasedAccount(ctx, 5*time.Minute, func(account *domain.Account, release func()) error {
		st, err := s.client.DownloadClipVideo(ctx, *account, clipID, opts)
		if err != nil {
			return err
		}
		out = st
		if !wait || st.VideoURL != "" || st.JobID == "" {
			return nil
		}
		deadline := time.Now().Add(4 * time.Minute)
		timer := time.NewTimer(0)
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		defer timer.Stop()
		for time.Now().Before(deadline) {
			cur, err := s.client.GetClipVideoStatus(ctx, *account, st.JobID)
			if err == nil {
				out = cur
				if strings.EqualFold(cur.Status, "complete") || strings.EqualFold(cur.Status, "failed") {
					break
				}
			}
			timer.Reset(2 * time.Second)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-timer.C:
			}
		}
		release()
		return nil
	})
	if err != nil {
		return out, err
	}
	if out.VideoURL != "" && s.cache != nil {
		if ref, err := s.cache.CacheURL(ctx, out.VideoURL); err == nil && ref.URL != "" {
			out.VideoURL = ref.URL
		}
	}
	return out, nil
}

func (s *StudioService) GetVideoStatus(ctx context.Context, jobID string) (VideoJobStatus, error) {
	var out VideoJobStatus
	err := s.withLeasedAccount(ctx, time.Minute, func(account *domain.Account, _ func()) error {
		var err error
		out, err = s.client.GetVideoStatus(ctx, *account, jobID)
		return err
	})
	return out, err
}

func (s *StudioService) GetMusicVideoStatus(ctx context.Context, id string) (map[string]any, error) {
	var out map[string]any
	err := s.withLeasedAccount(ctx, time.Minute, func(account *domain.Account, _ func()) error {
		var err error
		out, err = s.client.GetMusicVideoStatus(ctx, *account, id)
		return err
	})
	return out, err
}

func (s *StudioService) GetSocialVideoQuota(ctx context.Context) (map[string]any, error) {
	var out map[string]any
	err := s.withLeasedAccount(ctx, time.Minute, func(account *domain.Account, _ func()) error {
		var err error
		out, err = s.client.GetSocialVideoQuota(ctx, *account)
		return err
	})
	return out, err
}

// GetUpstreamModelsCached fetches GET /__api/models with a lock-free 5-minute TTL cache.
func (s *StudioService) GetUpstreamModelsCached(ctx context.Context, forceRefresh bool) ([]UpstreamModelInfo, error) {
	if !forceRefresh {
		if cached := s.upstreamModelsCache.Load(); cached != nil && time.Now().UnixNano() < cached.expiresAt {
			return cached.models, nil
		}
	}
	v, err, _ := s.upstreamModelsSF.Do("upstream_models", func() (any, error) {
		var models []UpstreamModelInfo
		err := s.withLeasedAccount(ctx, 30*time.Second, func(account *domain.Account, _ func()) error {
			var err error
			models, err = s.client.GetUpstreamModels(ctx, *account)
			return err
		})
		if err != nil {
			return nil, err
		}
		s.upstreamModelsCache.Store(&cachedUpstreamModels{
			models:    models,
			expiresAt: time.Now().Add(5 * time.Minute).UnixNano(),
		})
		return models, nil
	})
	if err != nil {
		return nil, err
	}
	return v.([]UpstreamModelInfo), nil
}

func (s *StudioService) ListAccountClips(ctx context.Context, limit, offset int, filter string) ([]ClipResult, error) {
	var out []ClipResult
	err := s.withLeasedAccount(ctx, time.Minute, func(account *domain.Account, _ func()) error {
		var err error
		out, err = s.client.GetAuthUserClips(ctx, *account, limit, offset, filter)
		return err
	})
	return out, err
}

func (s *StudioService) GetClipByID(ctx context.Context, clipID string) (*ClipResult, error) {
	var out *ClipResult
	err := s.withLeasedAccount(ctx, time.Minute, func(account *domain.Account, _ func()) error {
		clips, err := s.client.GetClips(ctx, *account, []string{strings.TrimSpace(clipID)})
		if err != nil {
			return err
		}
		if len(clips) == 0 {
			return store.ErrNotFound
		}
		c := clips[0]
		out = &c
		return nil
	})
	return out, err
}

// GetClipLyricsTimestamps fetches per-line/word lyric timings via direct tool call
// songs__get_lyrics_timestamps.
func (s *StudioService) GetClipLyricsTimestamps(ctx context.Context, clipID string) (map[string]any, error) {
	var out map[string]any
	err := s.withLeasedAccount(ctx, time.Minute, func(account *domain.Account, _ func()) error {
		_, jobID, err := s.client.SendToolCall(ctx, *account, "", "songs__get_lyrics_timestamps", map[string]any{
			"clip_id": strings.TrimSpace(clipID),
		}, "lyria-4", false)
		if err != nil {
			return err
		}
		res, err := s.client.StreamToolCallResult(ctx, *account, jobID, nil)
		if err != nil {
			return err
		}
		out = res.ReturnContent
		if out == nil {
			out = map[string]any{"clip_id": clipID, "raw_events": res.RawEvents}
		}
		return nil
	})
	return out, err
}

func (s *StudioService) GetAccountSettings(ctx context.Context) (UserSafetySettings, error) {
	var out UserSafetySettings
	err := s.withLeasedAccount(ctx, 30*time.Second, func(account *domain.Account, _ func()) error {
		var err error
		out, err = s.client.GetUserSafetySettings(ctx, *account)
		return err
	})
	return out, err
}

func (s *StudioService) UpdateAccountSettings(ctx context.Context, settings UserSafetySettings) (UserSafetySettings, error) {
	var out UserSafetySettings
	err := s.withLeasedAccount(ctx, 30*time.Second, func(account *domain.Account, _ func()) error {
		var err error
		out, err = s.client.UpdateUserSafetySettings(ctx, *account, settings)
		return err
	})
	return out, err
}

func (s *StudioService) RefreshAccountSubscription(ctx context.Context, accountID int64) (map[string]any, error) {
	account, err := s.db.GetAccount(ctx, accountID)
	if err != nil {
		return nil, err
	}
	res, err := s.client.RefreshBillingSubscription(ctx, *account)
	if err != nil {
		return nil, err
	}
	_, _ = s.accounts.RefreshCredits(ctx, accountID)
	return res, nil
}

func (s *StudioService) GetAccountBillingSummary(ctx context.Context, accountID int64) (map[string]any, error) {
	account, err := s.db.GetAccount(ctx, accountID)
	if err != nil {
		return nil, err
	}
	return s.client.GetBillingSummary(ctx, *account)
}

// AcquireRealtimeAccount leases an active account for a WebSocket realtime session.
func (s *StudioService) AcquireRealtimeAccount(ctx context.Context) (*domain.Account, func(), error) {
	return s.accounts.AcquireLeaseExcluding(ctx, nil, 30*time.Minute)
}

// Client exposes the underlying FlowMusicClient for WebSocket dialing.
func (s *StudioService) Client() *FlowMusicClient {
	return s.client
}

// UploadAudioLimitBytes caps audio upload body size (60 MB, matching Lyria 4 upstream limit).
const UploadAudioLimitBytes = 60 << 20

// ReadUploadBytes reads at most UploadAudioLimitBytes from r.
func ReadUploadBytes(r io.Reader) ([]byte, error) {
	data, err := io.ReadAll(io.LimitReader(r, UploadAudioLimitBytes+1))
	if err != nil {
		return nil, err
	}
	if len(data) > UploadAudioLimitBytes {
		return nil, fmt.Errorf("audio file exceeds 60MB upload limit")
	}
	if len(data) == 0 {
		return nil, fmt.Errorf("audio file is empty")
	}
	return data, nil
}
