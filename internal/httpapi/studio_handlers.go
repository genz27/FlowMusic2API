package httpapi

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	svc "flowmusic2api/internal/service"

	"github.com/go-chi/chi/v5"
)

func (s *Server) handleStudioGenerate(w http.ResponseWriter, r *http.Request) {
	var req struct {
		svc.StudioGenerateRequest
		Stream bool `json:"stream"`
	}
	if err := readJSON(r, &req); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, err)
		return
	}
	model, err := normalizeGenerationModel(req.Model)
	if err != nil {
		writeOpenAIError(w, http.StatusBadRequest, err)
		return
	}
	req.Model = model
	if strings.TrimSpace(req.Prompt) == "" && strings.TrimSpace(req.Lyrics) == "" && len(req.ReferenceClipIDs) == 0 {
		writeOpenAIError(w, http.StatusBadRequest, fmt.Errorf("prompt or lyrics is required"))
		return
	}
	if req.Stream {
		s.streamStudioOperation(r, w, func(onProgress svc.ProgressFunc) (svc.GenerationOutput, error) {
			return s.studio.GenerateMusic(r.Context(), req.StudioGenerateRequest, onProgress)
		})
		return
	}
	out, err := s.studio.GenerateMusic(r.Context(), req.StudioGenerateRequest, nil)
	if err != nil {
		writeOpenAIError(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"created":   time.Now().Unix(),
		"model":     model,
		"data":      audioGenerationData(out),
		"clips":     audioGenerationData(out),
		"flowmusic": out,
	})
}

func (s *Server) handleStudioEdit(w http.ResponseWriter, r *http.Request) {
	var req struct {
		svc.StudioEditRequest
		Stream bool `json:"stream"`
	}
	if err := readJSON(r, &req); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, err)
		return
	}
	if strings.TrimSpace(req.ReferenceClipID) == "" {
		writeOpenAIError(w, http.StatusBadRequest, fmt.Errorf("reference_clip_id is required"))
		return
	}
	if req.Model != "" {
		model, err := normalizeGenerationModel(req.Model)
		if err != nil {
			writeOpenAIError(w, http.StatusBadRequest, err)
			return
		}
		req.Model = model
	}
	if req.Stream {
		s.streamStudioOperation(r, w, func(onProgress svc.ProgressFunc) (svc.GenerationOutput, error) {
			return s.studio.EditMusic(r.Context(), req.StudioEditRequest, onProgress)
		})
		return
	}
	out, err := s.studio.EditMusic(r.Context(), req.StudioEditRequest, nil)
	if err != nil {
		writeOpenAIError(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"created":   time.Now().Unix(),
		"data":      audioGenerationData(out),
		"clips":     audioGenerationData(out),
		"flowmusic": out,
	})
}

func (s *Server) streamStudioOperation(r *http.Request, w http.ResponseWriter, run func(onProgress svc.ProgressFunc) (svc.GenerationOutput, error)) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-Accel-Buffering", "no")
	bw := bufio.NewWriter(w)
	flusher, _ := w.(http.Flusher)
	send := func(event string, payload any) {
		raw, err := json.Marshal(payload)
		if err != nil {
			return
		}
		_, _ = bw.WriteString("event: " + event + "\ndata: ")
		_, _ = bw.Write(raw)
		_, _ = bw.WriteString("\n\n")
		_ = bw.Flush()
		if flusher != nil {
			flusher.Flush()
		}
	}
	out, err := run(func(p svc.GenerationProgress) {
		send("progress", map[string]any{
			"stage":    p.Stage,
			"message":  p.Message,
			"progress": p.Progress,
		})
	})
	if err != nil {
		send("error", map[string]any{"error": err.Error()})
		_, _ = bw.WriteString("data: [DONE]\n\n")
		_ = bw.Flush()
		if flusher != nil {
			flusher.Flush()
		}
		return
	}
	send("result", map[string]any{
		"created":   time.Now().Unix(),
		"data":      audioGenerationData(out),
		"clips":     audioGenerationData(out),
		"flowmusic": out,
		"markdown":  renderGenerationMarkdown(out),
	})
	_, _ = bw.WriteString("data: [DONE]\n\n")
	_ = bw.Flush()
	if flusher != nil {
		flusher.Flush()
	}
}

func (s *Server) handleStudioSplitStems(w http.ResponseWriter, r *http.Request) {
	clipID := strings.TrimSpace(chi.URLParam(r, "clipID"))
	includeBase64 := strings.EqualFold(r.URL.Query().Get("include_base64"), "true") || r.URL.Query().Get("include_base64") == "1"
	if clipID == "" && r.Method == http.MethodPost {
		var req struct {
			ClipID        string `json:"clip_id"`
			IncludeBase64 bool   `json:"include_base64"`
		}
		if err := readJSON(r, &req); err != nil {
			writeOpenAIError(w, http.StatusBadRequest, err)
			return
		}
		clipID = strings.TrimSpace(req.ClipID)
		includeBase64 = includeBase64 || req.IncludeBase64
	}
	if clipID == "" {
		writeOpenAIError(w, http.StatusBadRequest, fmt.Errorf("clip_id is required"))
		return
	}
	stems, err := s.studio.SplitStems(r.Context(), clipID, includeBase64)
	if err != nil {
		writeOpenAIError(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"success": true,
		"clip_id": clipID,
		"stems":   stems,
	})
}

func (s *Server) handleStudioDownloadAudio(w http.ResponseWriter, r *http.Request) {
	clipID := strings.TrimSpace(chi.URLParam(r, "clipID"))
	format := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("format")))
	if format == "" {
		format = "mp3"
	}
	resp, cleanup, err := s.studio.DownloadClipAudio(r.Context(), clipID, format)
	if err != nil {
		writeOpenAIError(w, http.StatusBadGateway, err)
		return
	}
	defer cleanup()
	ct := resp.Header.Get("Content-Type")
	if ct == "" {
		switch format {
		case "wav":
			ct = "audio/wav"
		case "m4a":
			ct = "audio/mp4"
		default:
			ct = "audio/mpeg"
		}
	}
	w.Header().Set("Content-Type", ct)
	if cl := resp.Header.Get("Content-Length"); cl != "" {
		w.Header().Set("Content-Length", cl)
	}
	w.Header().Set("Content-Disposition", fmt.Sprintf(`attachment; filename="%s.%s"`, clipID, format))
	w.WriteHeader(http.StatusOK)
	_, _ = io.Copy(w, resp.Body)
}

func (s *Server) handleStudioBatchDownload(w http.ResponseWriter, r *http.Request) {
	var req struct {
		ClipIDs []string `json:"clip_ids"`
		Format  string   `json:"format"`
	}
	if err := readJSON(r, &req); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, err)
		return
	}
	res, err := s.studio.BatchDownloadClips(r.Context(), req.ClipIDs, req.Format)
	if err != nil {
		writeOpenAIError(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "data": res})
}

func (s *Server) handleStudioUploadAudio(w http.ResponseWriter, r *http.Request) {
	if err := r.ParseMultipartForm(32 << 20); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, fmt.Errorf("multipart form required: %w", err))
		return
	}
	file, header, err := r.FormFile("file")
	if err != nil {
		writeOpenAIError(w, http.StatusBadRequest, fmt.Errorf("file field is required: %w", err))
		return
	}
	defer file.Close()
	data, err := svc.ReadUploadBytes(file)
	if err != nil {
		writeOpenAIError(w, http.StatusBadRequest, err)
		return
	}
	fileType := strings.TrimSpace(header.Header.Get("Content-Type"))
	if fileType == "" || fileType == "application/octet-stream" {
		fileType = http.DetectContentType(data)
	}
	model := strings.TrimSpace(r.FormValue("model"))
	if model == "" {
		model = "lyria-4"
	}
	res, err := s.studio.UploadAudioAndConfirm(r.Context(), header.Filename, fileType, data, model)
	if err != nil {
		writeOpenAIError(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"success": true,
		"upload":  res,
		"clip_id": res.ClipID,
	})
}

func (s *Server) handleStudioRemoveVocals(w http.ResponseWriter, r *http.Request) {
	clipID := strings.TrimSpace(chi.URLParam(r, "clipID"))
	var opts map[string]any
	if r.Body != nil && r.ContentLength != 0 {
		_ = readJSON(r, &opts)
	}
	res, err := s.studio.RemoveVocals(r.Context(), clipID, opts)
	if err != nil {
		writeOpenAIError(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "clip_id": clipID, "data": res})
}

func (s *Server) handleStudioClipTranscription(w http.ResponseWriter, r *http.Request) {
	clipID := strings.TrimSpace(chi.URLParam(r, "clipID"))
	res, err := s.studio.GetClipTranscription(r.Context(), clipID)
	if err != nil {
		writeOpenAIError(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "clip_id": clipID, "data": res})
}

func (s *Server) handleStudioGenerateCover(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Prompt string `json:"prompt"`
	}
	if err := readJSON(r, &req); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, err)
		return
	}
	res, err := s.studio.GenerateCoverImage(r.Context(), req.Prompt)
	if err != nil {
		writeOpenAIError(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"created":  time.Now().Unix(),
		"image_id": res.ImageID,
		"url":      res.ImageURL,
		"data": []map[string]any{
			{
				"image_id":     res.ImageID,
				"url":          res.ImageURL,
				"original_url": res.OriginalURL,
			},
		},
	})
}

func (s *Server) handleStudioGenerateVideo(w http.ResponseWriter, r *http.Request) {
	var req svc.StudioVideoRequest
	if err := readJSON(r, &req); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, err)
		return
	}
	if strings.TrimSpace(req.Prompt) == "" && strings.TrimSpace(req.ImageID) == "" {
		writeOpenAIError(w, http.StatusBadRequest, fmt.Errorf("prompt or image_id is required"))
		return
	}
	res, err := s.studio.GenerateVideo(r.Context(), req)
	if err != nil {
		writeOpenAIError(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "video": res})
}

func (s *Server) handleStudioGenerateClipVideo(w http.ResponseWriter, r *http.Request) {
	var req struct {
		ClipID string         `json:"clip_id"`
		Preset string         `json:"preset,omitempty"`
		Wait   bool           `json:"wait"`
		Opts   map[string]any `json:"options,omitempty"`
	}
	if err := readJSON(r, &req); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, err)
		return
	}
	if strings.TrimSpace(req.ClipID) == "" {
		writeOpenAIError(w, http.StatusBadRequest, fmt.Errorf("clip_id is required"))
		return
	}
	opts := map[string]any{}
	for k, v := range req.Opts {
		opts[k] = v
	}
	if strings.TrimSpace(req.Preset) != "" {
		opts["preset"] = strings.TrimSpace(req.Preset)
	}
	res, err := s.studio.GenerateClipVideo(r.Context(), req.ClipID, opts, req.Wait)
	if err != nil {
		writeOpenAIError(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "video": res})
}

func (s *Server) handleStudioVideoStatus(w http.ResponseWriter, r *http.Request) {
	jobID := strings.TrimSpace(chi.URLParam(r, "jobID"))
	res, err := s.studio.GetVideoStatus(r.Context(), jobID)
	if err != nil {
		writeOpenAIError(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "video": res})
}

func (s *Server) handleStudioMusicVideoStatus(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(chi.URLParam(r, "videoID"))
	res, err := s.studio.GetMusicVideoStatus(r.Context(), id)
	if err != nil {
		writeOpenAIError(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "data": res})
}

func (s *Server) handleStudioSocialVideoQuota(w http.ResponseWriter, r *http.Request) {
	res, err := s.studio.GetSocialVideoQuota(r.Context())
	if err != nil {
		writeOpenAIError(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "quota": res})
}

func (s *Server) handleStudioUpstreamModels(w http.ResponseWriter, r *http.Request) {
	force := r.URL.Query().Get("refresh") == "1" || strings.EqualFold(r.URL.Query().Get("refresh"), "true")
	models, err := s.studio.GetUpstreamModelsCached(r.Context(), force)
	if err != nil {
		writeOpenAIError(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"success": true,
		"models":  models,
	})
}

func (s *Server) handleStudioListClips(w http.ResponseWriter, r *http.Request) {
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	offset, _ := strconv.Atoi(r.URL.Query().Get("offset"))
	filter := strings.TrimSpace(r.URL.Query().Get("filter"))
	clips, err := s.studio.ListAccountClips(r.Context(), limit, offset, filter)
	if err != nil {
		writeOpenAIError(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "clips": clips})
}

func (s *Server) handleStudioGetClip(w http.ResponseWriter, r *http.Request) {
	clipID := strings.TrimSpace(chi.URLParam(r, "clipID"))
	clip, err := s.studio.GetClipByID(r.Context(), clipID)
	if err != nil {
		writeOpenAIError(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "clip": clip})
}

func (s *Server) handleStudioClipLyricsTimestamps(w http.ResponseWriter, r *http.Request) {
	clipID := strings.TrimSpace(chi.URLParam(r, "clipID"))
	res, err := s.studio.GetClipLyricsTimestamps(r.Context(), clipID)
	if err != nil {
		writeOpenAIError(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "clip_id": clipID, "data": res})
}

func (s *Server) handleStudioGetAccountSettings(w http.ResponseWriter, r *http.Request) {
	settings, err := s.studio.GetAccountSettings(r.Context())
	if err != nil {
		writeOpenAIError(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "settings": settings})
}

func (s *Server) handleStudioUpdateAccountSettings(w http.ResponseWriter, r *http.Request) {
	var req svc.UserSafetySettings
	if err := readJSON(r, &req); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, err)
		return
	}
	settings, err := s.studio.UpdateAccountSettings(r.Context(), req)
	if err != nil {
		writeOpenAIError(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "settings": settings})
}

func (s *Server) handleAdminRefreshSubscription(w http.ResponseWriter, r *http.Request) {
	id, err := routeID(r, "tokenID")
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	res, err := s.studio.RefreshAccountSubscription(r.Context(), id)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "detail": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "subscription": res})
}

func (s *Server) handleAdminBillingSummary(w http.ResponseWriter, r *http.Request) {
	id, err := routeID(r, "tokenID")
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	res, err := s.studio.GetAccountBillingSummary(r.Context(), id)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "detail": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "summary": res})
}
