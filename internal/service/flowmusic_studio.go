package service

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"flowmusic2api/internal/domain"

	"github.com/gorilla/websocket"
)

// ToolCallStreamResult captures the structured output of a direct FlowMusic
// tool call (POST /__api/producer/tool-call or /__api/mono/tool-call).
type ToolCallStreamResult struct {
	JobID          string
	ConversationID string
	OperationIDs   []string
	ClipIDs        []string
	SongPlanID     string
	LyricsID       string
	Lyrics         string
	ReturnContent  map[string]any
	RawEvents      []string
}

// MonoStreamResult captures the result of a Mono conversation SSE run.
type MonoStreamResult struct {
	ConversationID string
	JobID          string
	OperationIDs   []string
	ClipIDs        []string
	GeneratedTitle string
	Outcome        string
	RawEvents      []string
}

// AudioUploadResult mirrors /__api/producer/upload-audio lifecycle results.
type AudioUploadResult struct {
	ClipID         string         `json:"clip_id"`
	OperationID    string         `json:"operation_id,omitempty"`
	Status         string         `json:"status"`
	Decision       string         `json:"decision,omitempty"`
	HasVocals      bool           `json:"has_vocals"`
	HasCIDMatch    bool           `json:"has_cid_match"`
	HasMinorVocals bool           `json:"has_minor_vocals"`
	Reason         string         `json:"reason,omitempty"`
	Raw            map[string]any `json:"raw,omitempty"`
}

// CoverImageResult mirrors POST /__api/generate/image.
type CoverImageResult struct {
	ImageID     string `json:"image_id"`
	ImageURL    string `json:"image_url"`
	OriginalURL string `json:"original_url,omitempty"`
}

// VideoJobStatus mirrors GET /__api/video/status/{id} and /__api/video/clip/{id}/status.
type VideoJobStatus struct {
	JobID     string         `json:"job_id,omitempty"`
	Status    string         `json:"status"`
	Progress  any            `json:"progress,omitempty"`
	VideoID   string         `json:"video_id,omitempty"`
	VideoURL  string         `json:"video_url,omitempty"`
	ImageURL  string         `json:"image_url,omitempty"`
	StartedAt string         `json:"started_at,omitempty"`
	Raw       map[string]any `json:"raw,omitempty"`
}

// UserSafetySettings mirrors /__api/users/settings/{enable-watermark,safe-mode}.
type UserSafetySettings struct {
	EnableWatermark *bool `json:"enable_watermark,omitempty"`
	SafeMode        *bool `json:"safe_mode,omitempty"`
}

func newToolCallUUID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	s := hex.EncodeToString(b[:])
	return s[0:8] + "-" + s[8:12] + "-" + s[12:16] + "-" + s[16:20] + "-" + s[20:32]
}

// ResolveAccountBearer returns the effective Supabase JWT or FlowBearer for an account.
func (c *FlowMusicClient) ResolveAccountBearer(account domain.Account) string {
	if bearer := extractSupabaseJWT(account.Cookies); bearer != "" {
		return bearer
	}
	return normalizeBearerToken(firstNonEmpty(account.AT, account.FlowBearer))
}

// StopConversation asks FlowMusic to cancel an in-flight generation conversation.
func (c *FlowMusicClient) StopConversation(ctx context.Context, account domain.Account, conversationID string, mono bool) error {
	conversationID = strings.TrimSpace(conversationID)
	if conversationID == "" {
		return nil
	}
	endpoint := c.cfg.FlowMusicBaseURL + "/__api/conversations/" + url.PathEscape(conversationID) + "/stop"
	if mono {
		endpoint = c.cfg.FlowMusicBaseURL + "/__api/mono/conversations/" + url.PathEscape(conversationID) + "/stop"
	}
	return c.doJSON(ctx, account.ProxyURL, http.MethodPost, endpoint, &account, map[string]any{}, nil, nil)
}

// SendToolCall invokes POST /__api/producer/tool-call (or /__api/mono/tool-call)
// to bypass the conversational LLM and directly execute a FlowMusic studio tool.
func (c *FlowMusicClient) SendToolCall(
	ctx context.Context,
	account domain.Account,
	conversationID string,
	toolName string,
	args map[string]any,
	model string,
	mono bool,
) (string, string, error) {
	modelSpec := flowModelSpec(model)
	clientCtx := map[string]any{
		"ghostwriter_version": modelSpec.GhostwriterVersion,
		"selected_model":      modelSpec.SelectedModel,
		"song_queue":          []any{},
		"lyrics_id_map":       map[string]any{},
		"client_platform":     "web",
	}
	if mono {
		clientCtx["is_mono_app"] = true
	}
	var convVal any
	if strings.TrimSpace(conversationID) != "" {
		convVal = strings.TrimSpace(conversationID)
	}
	body := map[string]any{
		"conversation_id": convVal,
		"part": map[string]any{
			"tool_name":    toolName,
			"args":         args,
			"tool_call_id": newToolCallUUID(),
			"part_kind":    "tool-call",
		},
		"client_context": clientCtx,
	}
	endpoint := c.cfg.FlowMusicBaseURL + "/__api/producer/tool-call"
	if mono {
		endpoint = c.cfg.FlowMusicBaseURL + "/__api/mono/tool-call"
	}
	var payload map[string]any
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodPost, endpoint, &account, body, &payload, nil); err != nil {
		return "", "", err
	}
	jobID := firstNonEmpty(findString(payload, "job_id"), findString(payload, "jobId"))
	convID := firstNonEmpty(findString(payload, "conversation_id"), findString(payload, "conversationId"), conversationID)
	if jobID == "" {
		return convID, "", fmt.Errorf("tool-call %s response missing job_id", toolName)
	}
	return convID, jobID, nil
}

// StreamToolCallResult reads the SSE stream for a direct tool-call job and extracts
// song_plan_id, lyrics_id, operation_ids, clip_ids, and tool-return content.
func (c *FlowMusicClient) StreamToolCallResult(
	ctx context.Context,
	account domain.Account,
	jobID string,
	onEvent func(ConversationStreamEvent),
) (ToolCallStreamResult, error) {
	out := ToolCallStreamResult{JobID: jobID}
	streamRes, err := c.StreamMessagesWithEvents(ctx, account, jobID, func(ev ConversationStreamEvent) {
		if onEvent != nil {
			onEvent(ev)
		}
		if ev.Event == "conversation_id" {
			var p map[string]any
			if json.Unmarshal([]byte(ev.Data), &p) == nil {
				if id := firstNonEmpty(findString(p, "id"), findString(p, "conversation_id")); id != "" {
					out.ConversationID = id
				}
			}
		}
		var payload map[string]any
		if json.Unmarshal([]byte(ev.Data), &payload) != nil {
			return
		}
		if cid := findString(payload, "conversation_id"); cid != "" && out.ConversationID == "" {
			out.ConversationID = cid
		}
		// Direct tool-call SSE may emit either "part" or "message" events containing tool-return content.
		extractToolReturn := func(node any) {
			m, ok := node.(map[string]any)
			if !ok {
				return
			}
			if sp := firstNonEmpty(findString(m, "song_plan_id"), findString(m, "songPlanId")); sp != "" {
				out.SongPlanID = sp
			}
			if lid := firstNonEmpty(findString(m, "lyrics_id"), findString(m, "lyricsId")); lid != "" {
				out.LyricsID = lid
			}
			if lyr := getString(m, "lyrics"); lyr != "" {
				out.Lyrics = lyr
			}
			if out.ReturnContent == nil {
				out.ReturnContent = m
			} else {
				for k, v := range m {
					out.ReturnContent[k] = v
				}
			}
		}
		if part, ok := payload["part"].(map[string]any); ok {
			if getString(part, "part_kind") == "tool-return" || ev.Status == "end" {
				if content, ok := part["content"].(map[string]any); ok {
					extractToolReturn(content)
				}
			}
		}
		if parts, ok := payload["parts"].([]any); ok {
			for _, item := range parts {
				if pm, ok := item.(map[string]any); ok && getString(pm, "part_kind") == "tool-return" {
					if content, ok := pm["content"].(map[string]any); ok {
						extractToolReturn(content)
					}
				}
			}
		}
		if sp := findString(payload, "song_plan_id"); sp != "" && out.SongPlanID == "" {
			out.SongPlanID = sp
		}
		if lid := findString(payload, "lyrics_id"); lid != "" && out.LyricsID == "" {
			out.LyricsID = lid
		}
	})
	out.RawEvents = streamRes.RawEvents
	out.OperationIDs = streamRes.OperationIDs
	out.ClipIDs = streamRes.ClipIDs
	return out, err
}

// GetOrCreateMonoMainChat fetches or initializes the account's persistent Mono chat.
func (c *FlowMusicClient) GetOrCreateMonoMainChat(ctx context.Context, account domain.Account) (string, error) {
	var payload map[string]any
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodPost, c.cfg.FlowMusicBaseURL+"/__api/mono/main-chat", &account, map[string]any{}, &payload, nil); err != nil {
		return "", err
	}
	id := firstNonEmpty(findString(payload, "conversation_id"), findString(payload, "id"))
	if id == "" {
		return "", fmt.Errorf("mono main-chat response missing conversation_id")
	}
	return id, nil
}

// StartMonoConversation submits a prompt using the new Mono dual-track endpoint
// POST /__api/mono/conversation with is_mono_app=true.
func (c *FlowMusicClient) StartMonoConversation(ctx context.Context, account domain.Account, conversationID, prompt, model string) (MonoStreamResult, error) {
	modelSpec := flowModelSpec(model)
	clientCtx := map[string]any{
		"is_mono_app":         true,
		"song_queue":          []any{},
		"selected_model":      modelSpec.SelectedModel,
		"lyrics_id_map":       map[string]any{},
		"ghostwriter_version": modelSpec.GhostwriterVersion,
		"client_platform":     "web",
	}
	body := map[string]any{
		"parts": []ConversationPart{
			{Content: buildMusicGenerationPrompt(prompt), PartKind: "user-prompt"},
		},
		"client_context": clientCtx,
		"model_name":     modelSpec.FlowMusicModelName,
		"mode":           modelSpec.FlowMusicMode,
		"client_send_id": newToolCallUUID(),
	}
	if strings.TrimSpace(conversationID) != "" {
		body["conversation_id"] = strings.TrimSpace(conversationID)
	}
	var payload map[string]any
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodPost, c.cfg.FlowMusicBaseURL+"/__api/mono/conversation", &account, body, &payload, nil); err != nil {
		return MonoStreamResult{}, err
	}
	res := MonoStreamResult{
		ConversationID: firstNonEmpty(findString(payload, "conversation_id"), findString(payload, "id"), conversationID),
		JobID:          firstNonEmpty(findString(payload, "job_id"), findString(payload, "jobId")),
		OperationIDs:   findOperationIDs(payload),
		ClipIDs:        findClipIDs(payload),
	}
	if res.ConversationID == "" && res.JobID == "" {
		return res, fmt.Errorf("mono conversation response missing conversation_id and job_id")
	}
	return res, nil
}

// StreamMonoConversation consumes the typed persistent SSE stream at
// GET /__api/mono/conversations/{id}/stream until run_ended/complete/final.
func (c *FlowMusicClient) StreamMonoConversation(
	ctx context.Context,
	account domain.Account,
	conversationID string,
	onProgress func(stage, message string),
) (MonoStreamResult, error) {
	result := MonoStreamResult{ConversationID: conversationID}
	var cancel context.CancelFunc
	var idleTimedOut atomic.Bool
	idleTimeout := c.cfg.StreamIdleTimeout
	if idleTimeout > 0 {
		ctx, cancel = context.WithCancel(ctx)
		defer cancel()
	}
	streamURL := c.cfg.FlowMusicBaseURL + "/__api/mono/conversations/" + url.PathEscape(conversationID) + "/stream?last_id=0&heartbeat=true&activity=true&typed_stream=true&task_events=true"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, streamURL, nil)
	if err != nil {
		return result, err
	}
	c.applyFlowHeaders(req, &account)
	resp, err := c.getStreamHTTPClient(account.ProxyURL).Do(req)
	if err != nil {
		return result, err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		uerr := &upstreamHTTPError{
			Operation:  "mono stream conversation",
			StatusCode: resp.StatusCode,
			Body:       string(body),
		}
		if resp.StatusCode == http.StatusTooManyRequests {
			uerr.RetryAfter = parseRateLimitRetryAfter(resp.Header)
		}
		return result, uerr
	}
	var idleTimer *time.Timer
	if idleTimeout > 0 {
		idleTimer = time.AfterFunc(idleTimeout, func() {
			idleTimedOut.Store(true)
			cancel()
		})
		defer idleTimer.Stop()
	}
	resetIdle := func() {
		if idleTimer == nil {
			return
		}
		if !idleTimer.Stop() && idleTimedOut.Load() {
			return
		}
		idleTimer.Reset(idleTimeout)
	}

	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 0, 64*1024), 8*1024*1024)
	var currentEvent string
	for scanner.Scan() {
		line := scanner.Text()
		resetIdle()
		if strings.HasPrefix(line, "event:") {
			currentEvent = strings.TrimSpace(strings.TrimPrefix(line, "event:"))
			continue
		}
		if !strings.HasPrefix(line, "data:") {
			continue
		}
		data := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
		if data == "" || data == "[DONE]" {
			if data == "[DONE]" {
				break
			}
			continue
		}
		if currentEvent == "heartbeat" {
			continue
		}
		result.RawEvents = append(result.RawEvents, data)
		var parsed any
		if json.Unmarshal([]byte(data), &parsed) != nil {
			continue
		}
		convTmp := ConversationResult{OperationIDs: result.OperationIDs, ClipIDs: result.ClipIDs}
		collectIDsFromValue(parsed, &convTmp)
		result.OperationIDs = convTmp.OperationIDs
		result.ClipIDs = convTmp.ClipIDs

		payloadMap, _ := parsed.(map[string]any)
		switch currentEvent {
		case "activity":
			if msg := firstNonEmpty(findString(payloadMap, "label"), findString(payloadMap, "title"), findString(payloadMap, "message")); msg != "" && onProgress != nil {
				onProgress("mono_activity", "Mono 状态: "+truncate(msg, 120))
			}
		case "part_started", "part_finalized", "part":
			ev := parseConversationStreamEventFromMap("part", data, payloadMap)
			if onProgress != nil {
				for _, m := range ev.ProgressMessages() {
					onProgress("upstream_stream", m)
				}
			}
		case "task_status":
			status := firstNonEmpty(getNestedString(payloadMap, "state", "status"), findString(payloadMap, "status"))
			if onProgress != nil && status != "" {
				onProgress("polling", "Mono 任务状态: "+status)
			}
			if len(result.ClipIDs) > 0 && (status == "succeeded" || status == "complete" || status == "completed") {
				result.Outcome = "completed"
				return result, nil
			}
		case "generated_title", "generated-title":
			if title := findString(payloadMap, "title"); title != "" {
				result.GeneratedTitle = title
				if onProgress != nil {
					onProgress("upstream_stream", "已生成歌曲标题: "+truncate(title, 120))
				}
			}
		case "error":
			msg := firstNonEmpty(findString(payloadMap, "message"), findString(payloadMap, "error"), data)
			return result, fmt.Errorf("mono stream error: %s", truncate(msg, 300))
		case "run_ended", "complete", "final":
			result.Outcome = firstNonEmpty(findString(payloadMap, "outcome"), "completed")
			return result, nil
		}
	}
	if err := scanner.Err(); err != nil {
		if idleTimedOut.Load() {
			return result, fmt.Errorf("mono stream idle timeout after %s", idleTimeout)
		}
		return result, err
	}
	return result, nil
}

// DownloadClipAudio streams GET /__api/download/audio/{clipID}?format=mp3|wav|m4a
// directly from FlowMusic using the pooled HTTP/2 client. Caller must close Resp.Body.
func (c *FlowMusicClient) DownloadClipAudio(ctx context.Context, account domain.Account, clipID, format string) (*http.Response, error) {
	clipID = strings.TrimSpace(clipID)
	if clipID == "" {
		return nil, fmt.Errorf("clip_id is required")
	}
	format = strings.ToLower(strings.TrimSpace(format))
	switch format {
	case "", "mp3", "wav", "m4a":
	default:
		return nil, fmt.Errorf("unsupported audio format %q (allowed: mp3, wav, m4a)", format)
	}
	if format == "" {
		format = "mp3"
	}
	endpoint := c.cfg.FlowMusicBaseURL + "/__api/download/audio/" + url.PathEscape(clipID) + "?format=" + url.QueryEscape(format)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, err
	}
	c.applyFlowHeaders(req, &account)
	resp, err := c.getStreamHTTPClient(account.ProxyURL).Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()
		uerr := &upstreamHTTPError{
			Operation:  "download clip audio",
			StatusCode: resp.StatusCode,
			Body:       string(body),
		}
		if resp.StatusCode == http.StatusTooManyRequests {
			uerr.RetryAfter = parseRateLimitRetryAfter(resp.Header)
		}
		return nil, uerr
	}
	return resp, nil
}

// BatchDownloadClips invokes POST /__api/batch-download-clip.
func (c *FlowMusicClient) BatchDownloadClips(ctx context.Context, account domain.Account, clipIDs []string, format string) (map[string]any, error) {
	if len(clipIDs) == 0 {
		return nil, fmt.Errorf("clip_ids is required")
	}
	body := map[string]any{"clip_ids": clipIDs}
	if strings.TrimSpace(format) != "" {
		body["format"] = strings.ToLower(strings.TrimSpace(format))
	}
	var payload map[string]any
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodPost, c.cfg.FlowMusicBaseURL+"/__api/batch-download-clip", &account, body, &payload, nil); err != nil {
		return nil, err
	}
	return payload, nil
}

// UploadAudio uploads an audio file via multipart POST /__api/producer/upload-audio.
func (c *FlowMusicClient) UploadAudio(ctx context.Context, account domain.Account, filename, fileType string, data io.Reader, selectedModel string) (AudioUploadResult, error) {
	if strings.TrimSpace(filename) == "" {
		filename = "upload.mp3"
	}
	if strings.TrimSpace(fileType) == "" {
		fileType = "audio/mpeg"
	}
	var buf bytes.Buffer
	writer := multipart.NewWriter(&buf)
	part, err := writer.CreateFormFile("file", filename)
	if err != nil {
		return AudioUploadResult{}, err
	}
	if _, err := io.Copy(part, data); err != nil {
		return AudioUploadResult{}, err
	}
	_ = writer.WriteField("file_type", fileType)
	_ = writer.WriteField("filename", filename)
	if strings.TrimSpace(selectedModel) != "" {
		_ = writer.WriteField("selected_model", strings.TrimSpace(selectedModel))
	}
	if err := writer.Close(); err != nil {
		return AudioUploadResult{}, err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.cfg.FlowMusicBaseURL+"/__api/producer/upload-audio", &buf)
	if err != nil {
		return AudioUploadResult{}, err
	}
	c.applyFlowHeaders(req, &account)
	req.Header.Set("Content-Type", writer.FormDataContentType())
	resp, err := c.getHTTPClient(account.ProxyURL).Do(req)
	if err != nil {
		return AudioUploadResult{}, err
	}
	defer resp.Body.Close()
	respBody, err := io.ReadAll(io.LimitReader(resp.Body, 4*1024*1024))
	if err != nil {
		return AudioUploadResult{}, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		uerr := &upstreamHTTPError{
			Operation:  "upload audio",
			StatusCode: resp.StatusCode,
			Body:       string(respBody),
		}
		if resp.StatusCode == http.StatusTooManyRequests {
			uerr.RetryAfter = parseRateLimitRetryAfter(resp.Header)
		}
		return AudioUploadResult{}, uerr
	}
	var payload map[string]any
	if err := json.Unmarshal(respBody, &payload); err != nil {
		return AudioUploadResult{}, err
	}
	return AudioUploadResult{
		ClipID:      firstNonEmpty(findString(payload, "clip_id"), findString(payload, "id")),
		OperationID: firstNonEmpty(findString(payload, "operation_id"), findString(payload, "op_id")),
		Status:      firstNonEmpty(findString(payload, "status"), "pending"),
		Raw:         payload,
	}, nil
}

// GetUploadCheckStatus polls GET /__api/producer/upload-audio/{clipID}/upload-check-status.
func (c *FlowMusicClient) GetUploadCheckStatus(ctx context.Context, account domain.Account, clipID, operationID string) (AudioUploadResult, error) {
	endpoint := c.cfg.FlowMusicBaseURL + "/__api/producer/upload-audio/" + url.PathEscape(strings.TrimSpace(clipID)) + "/upload-check-status"
	if strings.TrimSpace(operationID) != "" {
		endpoint += "?operation_id=" + url.QueryEscape(strings.TrimSpace(operationID))
	}
	var payload map[string]any
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodGet, endpoint, &account, nil, &payload, nil); err != nil {
		return AudioUploadResult{}, err
	}
	return AudioUploadResult{
		ClipID:         firstNonEmpty(findString(payload, "clip_id"), clipID),
		OperationID:    firstNonEmpty(findString(payload, "operation_id"), operationID),
		Status:         findString(payload, "status"),
		Decision:       findString(payload, "decision"),
		HasVocals:      findBool(payload, "has_vocals"),
		HasCIDMatch:    findBool(payload, "has_cid_match"),
		HasMinorVocals: findBool(payload, "has_minor_vocals"),
		Reason:         findString(payload, "reason"),
		Raw:            payload,
	}, nil
}

// ConfirmAudioUpload invokes POST /__api/producer/upload-audio/{clipID}/confirm.
func (c *FlowMusicClient) ConfirmAudioUpload(ctx context.Context, account domain.Account, clipID, operationID string) (AudioUploadResult, error) {
	endpoint := c.cfg.FlowMusicBaseURL + "/__api/producer/upload-audio/" + url.PathEscape(strings.TrimSpace(clipID)) + "/confirm"
	body := map[string]any{}
	if strings.TrimSpace(operationID) != "" {
		body["operation_id"] = strings.TrimSpace(operationID)
	}
	var payload map[string]any
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodPost, endpoint, &account, body, &payload, nil); err != nil {
		return AudioUploadResult{}, err
	}
	return AudioUploadResult{
		ClipID:      firstNonEmpty(findString(payload, "clip_id"), clipID),
		OperationID: operationID,
		Status:      "uploaded",
		Decision:    "allowed",
		Raw:         payload,
	}, nil
}

// RemoveVocals invokes POST /__api/producer/upload-audio/{clipID}/remove-vocals.
func (c *FlowMusicClient) RemoveVocals(ctx context.Context, account domain.Account, clipID string, opts map[string]any) (map[string]any, error) {
	clipID = strings.TrimSpace(clipID)
	if clipID == "" {
		return nil, fmt.Errorf("clip_id is required")
	}
	if opts == nil {
		opts = map[string]any{}
	}
	var payload map[string]any
	endpoint := c.cfg.FlowMusicBaseURL + "/__api/producer/upload-audio/" + url.PathEscape(clipID) + "/remove-vocals"
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodPost, endpoint, &account, opts, &payload, nil); err != nil {
		return nil, err
	}
	return payload, nil
}

// GetClipTranscriptionStatus queries GET /__api/v2/clip/{clipID}/transcription-status.
func (c *FlowMusicClient) GetClipTranscriptionStatus(ctx context.Context, account domain.Account, clipID string) (map[string]any, error) {
	clipID = strings.TrimSpace(clipID)
	if clipID == "" {
		return nil, fmt.Errorf("clip_id is required")
	}
	var payload map[string]any
	endpoint := c.cfg.FlowMusicBaseURL + "/__api/v2/clip/" + url.PathEscape(clipID) + "/transcription-status"
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodGet, endpoint, &account, nil, &payload, nil); err != nil {
		return nil, err
	}
	return payload, nil
}

// GenerateCoverImage invokes POST /__api/generate/image.
func (c *FlowMusicClient) GenerateCoverImage(ctx context.Context, account domain.Account, prompt, imgType string) (CoverImageResult, error) {
	prompt = strings.TrimSpace(prompt)
	if prompt == "" {
		return CoverImageResult{}, fmt.Errorf("prompt is required")
	}
	if strings.TrimSpace(imgType) == "" {
		imgType = "clip"
	}
	var payload map[string]any
	body := map[string]any{
		"prompt": prompt,
		"type":   imgType,
	}
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodPost, c.cfg.FlowMusicBaseURL+"/__api/generate/image", &account, body, &payload, nil); err != nil {
		return CoverImageResult{}, err
	}
	imgURL := firstNonEmpty(findString(payload, "image_url"), findString(payload, "url"), findString(payload, "src"))
	return CoverImageResult{
		ImageID:     firstNonEmpty(findString(payload, "image_id"), findString(payload, "id")),
		ImageURL:    imgURL,
		OriginalURL: imgURL,
	}, nil
}

// GenerateVideo invokes POST /__api/video/generate (Veo 3.1 Fast).
func (c *FlowMusicClient) GenerateVideo(ctx context.Context, account domain.Account, imageID, prompt string) (string, error) {
	body := map[string]any{
		"prompt": strings.TrimSpace(prompt),
	}
	if strings.TrimSpace(imageID) != "" {
		body["image_id"] = strings.TrimSpace(imageID)
	}
	var payload map[string]any
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodPost, c.cfg.FlowMusicBaseURL+"/__api/video/generate", &account, body, &payload, nil); err != nil {
		return "", err
	}
	jobID := firstNonEmpty(findString(payload, "job_id"), findString(payload, "id"))
	if jobID == "" {
		return "", fmt.Errorf("video/generate response missing job_id")
	}
	return jobID, nil
}

// GetVideoStatus polls GET /__api/video/status/{jobID}.
func (c *FlowMusicClient) GetVideoStatus(ctx context.Context, account domain.Account, jobID string) (VideoJobStatus, error) {
	var payload map[string]any
	endpoint := c.cfg.FlowMusicBaseURL + "/__api/video/status/" + url.PathEscape(strings.TrimSpace(jobID))
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodGet, endpoint, &account, nil, &payload, nil); err != nil {
		return VideoJobStatus{}, err
	}
	return VideoJobStatus{
		JobID:     jobID,
		Status:    findString(payload, "status"),
		Progress:  findValue(payload, "progress"),
		VideoID:   findString(payload, "video_id"),
		VideoURL:  firstNonEmpty(findString(payload, "video_url"), findString(payload, "url")),
		ImageURL:  findString(payload, "image_url"),
		StartedAt: findString(payload, "started_at"),
		Raw:       payload,
	}, nil
}

// DownloadClipVideo invokes POST /__api/video/clip to render a clip's music video.
func (c *FlowMusicClient) DownloadClipVideo(ctx context.Context, account domain.Account, clipID string, opts map[string]any) (VideoJobStatus, error) {
	clipID = strings.TrimSpace(clipID)
	if clipID == "" {
		return VideoJobStatus{}, fmt.Errorf("clip_id is required")
	}
	body := map[string]any{"clip_id": clipID}
	for k, v := range opts {
		if k != "clip_id" {
			body[k] = v
		}
	}
	var payload map[string]any
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodPost, c.cfg.FlowMusicBaseURL+"/__api/video/clip", &account, body, &payload, nil); err != nil {
		return VideoJobStatus{}, err
	}
	return VideoJobStatus{
		JobID:    firstNonEmpty(findString(payload, "job_id"), findString(payload, "id")),
		Status:   firstNonEmpty(findString(payload, "status"), "generating"),
		VideoURL: firstNonEmpty(findString(payload, "video_url"), findString(payload, "url")),
		Raw:      payload,
	}, nil
}

// GetClipVideoStatus polls GET /__api/video/clip/{jobID}/status.
func (c *FlowMusicClient) GetClipVideoStatus(ctx context.Context, account domain.Account, jobID string) (VideoJobStatus, error) {
	var payload map[string]any
	endpoint := c.cfg.FlowMusicBaseURL + "/__api/video/clip/" + url.PathEscape(strings.TrimSpace(jobID)) + "/status"
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodGet, endpoint, &account, nil, &payload, nil); err != nil {
		return VideoJobStatus{}, err
	}
	return VideoJobStatus{
		JobID:    jobID,
		Status:   findString(payload, "status"),
		Progress: findValue(payload, "progress"),
		VideoURL: firstNonEmpty(findString(payload, "video_url"), findString(payload, "url")),
		Raw:      payload,
	}, nil
}

// GetMusicVideoStatus queries GET /__api/music-video/{id}/status.
func (c *FlowMusicClient) GetMusicVideoStatus(ctx context.Context, account domain.Account, id string) (map[string]any, error) {
	var payload map[string]any
	endpoint := c.cfg.FlowMusicBaseURL + "/__api/music-video/" + url.PathEscape(strings.TrimSpace(id)) + "/status"
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodGet, endpoint, &account, nil, &payload, nil); err != nil {
		return nil, err
	}
	return payload, nil
}

// GetSocialVideoQuota queries GET /__api/music-video/social-quota.
func (c *FlowMusicClient) GetSocialVideoQuota(ctx context.Context, account domain.Account) (map[string]any, error) {
	var payload map[string]any
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodGet, c.cfg.FlowMusicBaseURL+"/__api/music-video/social-quota", &account, nil, &payload, nil); err != nil {
		return nil, err
	}
	return payload, nil
}

// GetAuthUserClips fetches generated clips from GET /__api/clips/auth-user.
func (c *FlowMusicClient) GetAuthUserClips(ctx context.Context, account domain.Account, limit, offset int, filter string) ([]ClipResult, error) {
	if limit <= 0 || limit > 100 {
		limit = 30
	}
	if offset < 0 {
		offset = 0
	}
	q := url.Values{}
	q.Set("limit", strconv.Itoa(limit))
	q.Set("offset", strconv.Itoa(offset))
	if strings.TrimSpace(filter) != "" {
		q.Set("filter", strings.TrimSpace(filter))
	}
	var payload map[string]any
	endpoint := c.cfg.FlowMusicBaseURL + "/__api/clips/auth-user?" + q.Encode()
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodGet, endpoint, &account, nil, &payload, nil); err != nil {
		return nil, err
	}
	return clipsFromPayload(payload), nil
}

// RefreshBillingSubscription triggers POST /__api/billing/subscription/refresh.
func (c *FlowMusicClient) RefreshBillingSubscription(ctx context.Context, account domain.Account) (map[string]any, error) {
	var payload map[string]any
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodPost, c.cfg.FlowMusicBaseURL+"/__api/billing/subscription/refresh", &account, map[string]any{}, &payload, nil); err != nil {
		return nil, err
	}
	return payload, nil
}

// GetBillingSummary queries GET /__api/billing/summary.
func (c *FlowMusicClient) GetBillingSummary(ctx context.Context, account domain.Account) (map[string]any, error) {
	var payload map[string]any
	if err := c.doJSON(ctx, account.ProxyURL, http.MethodGet, c.cfg.FlowMusicBaseURL+"/__api/billing/summary", &account, nil, &payload, nil); err != nil {
		return nil, err
	}
	return payload, nil
}

// GetUserSafetySettings concurrently fetches watermark and safe-mode settings.
func (c *FlowMusicClient) GetUserSafetySettings(ctx context.Context, account domain.Account) (UserSafetySettings, error) {
	var (
		wmPayload map[string]any
		smPayload map[string]any
		wmErr     error
		smErr     error
	)
	done := make(chan struct{})
	go func() {
		defer close(done)
		wmErr = c.doJSON(ctx, account.ProxyURL, http.MethodGet, c.cfg.FlowMusicBaseURL+"/__api/users/settings/enable-watermark", &account, nil, &wmPayload, nil)
	}()
	smErr = c.doJSON(ctx, account.ProxyURL, http.MethodGet, c.cfg.FlowMusicBaseURL+"/__api/users/settings/safe-mode", &account, nil, &smPayload, nil)
	<-done
	if wmErr != nil && smErr != nil {
		return UserSafetySettings{}, wmErr
	}
	var out UserSafetySettings
	if wmErr == nil && wmPayload != nil {
		v := findBool(wmPayload, "enable_watermark")
		out.EnableWatermark = &v
	}
	if smErr == nil && smPayload != nil {
		v := findBool(smPayload, "safe_mode")
		out.SafeMode = &v
	}
	return out, nil
}

// UpdateUserSafetySettings updates watermark and/or safe-mode settings on FlowMusic.
func (c *FlowMusicClient) UpdateUserSafetySettings(ctx context.Context, account domain.Account, settings UserSafetySettings) (UserSafetySettings, error) {
	if settings.EnableWatermark != nil {
		body := map[string]any{"enable_watermark": *settings.EnableWatermark}
		if err := c.doJSON(ctx, account.ProxyURL, http.MethodPatch, c.cfg.FlowMusicBaseURL+"/__api/users/settings/enable-watermark", &account, body, nil, nil); err != nil {
			return UserSafetySettings{}, err
		}
	}
	if settings.SafeMode != nil {
		body := map[string]any{"safe_mode": *settings.SafeMode}
		if err := c.doJSON(ctx, account.ProxyURL, http.MethodPatch, c.cfg.FlowMusicBaseURL+"/__api/users/settings/safe-mode", &account, body, nil, nil); err != nil {
			return UserSafetySettings{}, err
		}
	}
	return c.GetUserSafetySettings(ctx, account)
}

// UpstreamWebSocketURL resolves the upstream WebSocket URL (wss://wb.flowmusic.app<path>
// in production, or matching the configured base host/scheme for local test servers).
func (c *FlowMusicClient) UpstreamWebSocketURL(wsPath string) string {
	if !strings.HasPrefix(wsPath, "/") {
		wsPath = "/" + wsPath
	}
	parsed, err := url.Parse(strings.TrimSpace(c.cfg.FlowMusicBaseURL))
	if err != nil || parsed.Host == "" {
		return "wss://wb.flowmusic.app" + wsPath
	}
	scheme := "wss"
	if parsed.Scheme == "http" {
		scheme = "ws"
	}
	host := parsed.Host
	if strings.EqualFold(host, "www.flowmusic.app") || strings.EqualFold(host, "flowmusic.app") {
		host = "wb.flowmusic.app"
	}
	return scheme + "://" + host + wsPath
}

// DialUpstreamWebSocket opens a proxy-aware WebSocket connection to FlowMusic's
// realtime backend (/ws/realtime or /ws).
func (c *FlowMusicClient) DialUpstreamWebSocket(ctx context.Context, account domain.Account, wsPath string) (*websocket.Conn, error) {
	dialer := websocket.Dialer{
		HandshakeTimeout: 20 * time.Second,
		Proxy:            http.ProxyFromEnvironment,
		TLSClientConfig:  &tls.Config{InsecureSkipVerify: c.cfg.TLSInsecureSkipVerify},
	}
	if rawProxy := strings.TrimSpace(account.ProxyURL); rawProxy != "" {
		if pu, err := url.Parse(rawProxy); err == nil {
			dialer.Proxy = http.ProxyURL(pu)
		}
	}
	headers := http.Header{}
	headers.Set("Origin", c.cfg.FlowMusicBaseURL)
	headers.Set("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome Safari")
	if bearer := c.ResolveAccountBearer(account); bearer != "" {
		headers.Set("Authorization", "Bearer "+bearer)
	}
	conn, _, err := dialer.DialContext(ctx, c.UpstreamWebSocketURL(wsPath), headers)
	if err != nil {
		return nil, err
	}
	return conn, nil
}

func findBool(value any, key string) bool {
	if raw := findValue(value, key); raw != nil {
		switch v := raw.(type) {
		case bool:
			return v
		case string:
			return strings.EqualFold(strings.TrimSpace(v), "true")
		case float64:
			return v != 0
		}
	}
	return false
}
