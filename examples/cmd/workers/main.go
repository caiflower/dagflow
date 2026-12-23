package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	sdk "github.com/caiflower/dagflow/clients/go"
)

type scriptInput struct {
	Title          string `json:"title"`
	SceneCount     int    `json:"sceneCount"`
	DurationSec    int    `json:"durationSec"`
	Fail           bool   `json:"fail"`
	DownstreamFail bool   `json:"downstreamFail"`
}

type asyncTaskInput struct {
	Title       string `json:"title"`
	DurationSec int    `json:"durationSec"`
	Fail        bool   `json:"fail"`
}

func main() {
	engineGRPC := flag.String("engine-grpc", "127.0.0.1:50051", "DAGFlow gRPC engine address")
	engineHTTP := flag.String("engine-http", "http://127.0.0.1:8080", "DAGFlow HTTP API base URL")
	mediaAddr := flag.String("media-addr", "127.0.0.1:18081", "worker-media gRPC listen address")
	renderAddr := flag.String("render-addr", "127.0.0.1:18082", "worker-render gRPC listen address")
	httpAddr := flag.String("http-addr", "127.0.0.1:18090", "mock-http listen address")
	accessKey := flag.String("access-key", os.Getenv("DAGFLOW_ACCESS_KEY"), "optional DAGFlow access key for gRPC auth")
	secretKey := flag.String("secret-key", os.Getenv("DAGFLOW_SECRET_KEY"), "optional DAGFlow secret key for gRPC auth")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var wg sync.WaitGroup

	// 1. worker-media: sync remoteFunc worker (script validation + final merge/QC).
	wg.Add(1)
	go func() {
		defer wg.Done()
		runMediaWorker(ctx, *engineGRPC, *mediaAddr, *accessKey, *secretKey)
	}()

	// 2. worker-render: async remoteFunc worker (long-running video rendering with progress).
	wg.Add(1)
	go func() {
		defer wg.Done()
		runRenderWorker(ctx, *engineGRPC, *renderAddr, *accessKey, *secretKey)
	}()

	// 3. mock-http: sync + async HTTP mock service (TTS async callback + sync publish notify).
	wg.Add(1)
	go func() {
		defer wg.Done()
		runMockHTTPServer(ctx, *httpAddr, *engineHTTP)
	}()

	log.Printf("[examples] all workers starting (engine gRPC=%s, HTTP=%s)", *engineGRPC, *engineHTTP)
	<-ctx.Done()
	log.Printf("[examples] shutting down workers...")
	wg.Wait()
	log.Printf("[examples] all workers stopped")
}

func runMediaWorker(ctx context.Context, engineAddr, listenAddr, accessKey, secretKey string) {
	s := sdk.New(sdk.Config{
		NodeID:         "worker-media-1",
		EngineAddr:     engineAddr,
		ListenAddr:     listenAddr,
		AccessKey:      accessKey,
		SecretKey:      secretKey,
		MaxConcurrency: 16,
	})

	sdk.Register(s, "validate_script", func(ctx context.Context, in scriptInput) (map[string]any, error) {
		title := in.Title
		if title == "" {
			title = "DAGFlow Demo Video"
		}
		scenes := in.SceneCount
		if scenes <= 0 {
			scenes = 6
		}
		log.Printf("[worker-media] validate_script title=%q scenes=%d", title, scenes)
		select {
		case <-time.After(800 * time.Millisecond):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		if in.Fail {
			return nil, fmt.Errorf("script validation failed: requested by input.fail=true")
		}
		out := map[string]any{
			"title":      title,
			"sceneCount": scenes,
			"status":     "validated",
			"storyboard": fmt.Sprintf("sb-%d", time.Now().Unix()),
		}
		if in.DurationSec > 0 {
			out["durationSec"] = in.DurationSec
		}
		if in.DownstreamFail {
			out["fail"] = true
		}
		return out, nil
	})

	sdk.Register(s, "merge_and_qc", func(ctx context.Context, in map[string]any) (map[string]any, error) {
		log.Printf("[worker-media] merge_and_qc input=%v", in)
		select {
		case <-time.After(1 * time.Second):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		return map[string]any{
			"outputUrl":  fmt.Sprintf("https://cdn.local.test/videos/final-%d.mp4", time.Now().Unix()),
			"resolution": "1920x1080",
			"qcPassed":   true,
		}, nil
	})

	log.Printf("[worker-media] listening on %s (funcs: validate_script, merge_and_qc)", listenAddr)
	if err := s.Start(ctx); err != nil && ctx.Err() == nil {
		log.Printf("[worker-media] exited with error: %v", err)
	}
}

func runRenderWorker(ctx context.Context, engineAddr, listenAddr, accessKey, secretKey string) {
	s := sdk.New(sdk.Config{
		NodeID:              "worker-render-1",
		EngineAddr:          engineAddr,
		ListenAddr:          listenAddr,
		AccessKey:           accessKey,
		SecretKey:           secretKey,
		MaxConcurrency:      8,
		MaxAsyncConcurrency: 8,
	})

	sdk.RegisterAsync(s, "render_video", func(ctx context.Context, in asyncTaskInput, reporter *sdk.ProgressReporter) (map[string]any, error) {
		totalSec := in.DurationSec
		if totalSec <= 0 {
			totalSec = 12
		}
		stages := []struct {
			pct int32
			msg string
		}{
			{10, "加载分镜与模型资产..."},
			{30, "生成关键帧 (1/3)..."},
			{55, "渲染高清画面 (2/3)..."},
			{80, "合成特效与光影 (3/3)..."},
			{95, "编码导出 MP4 视频..."},
		}
		stepDur := time.Duration(totalSec) * time.Second / time.Duration(len(stages))
		if stepDur < 300*time.Millisecond {
			stepDur = 300 * time.Millisecond
		}

		log.Printf("[worker-render] render_video started (durationSec=%d, fail=%v)", totalSec, in.Fail)
		for i, st := range stages {
			if reporter != nil {
				cancelled, err := reporter.Report(ctx, st.pct, st.msg)
				if err != nil {
					log.Printf("[worker-render] report progress error: %v", err)
				} else if cancelled {
					log.Printf("[worker-render] task cancelled by engine")
					return nil, context.Canceled
				}
			}
			select {
			case <-time.After(stepDur):
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			if in.Fail && i == 2 {
				return nil, fmt.Errorf("gpu render OOM at stage %d%% (requested by input.fail=true)", st.pct)
			}
		}

		if reporter != nil {
			_, _ = reporter.Report(ctx, 100, "视频渲染完成")
		}
		return map[string]any{
			"videoTrack":  fmt.Sprintf("s3://local-render/video-%d.mp4", time.Now().Unix()),
			"frames":      360,
			"durationSec": totalSec,
		}, nil
	}, sdk.WithMaxConcurrency(4))

	log.Printf("[worker-render] listening on %s (async func: render_video)", listenAddr)
	if err := s.Start(ctx); err != nil && ctx.Err() == nil {
		log.Printf("[worker-render] exited with error: %v", err)
	}
}

func runMockHTTPServer(ctx context.Context, listenAddr, engineHTTP string) {
	mux := http.NewServeMux()

	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"status": "ok"})
	})

	// Async HTTP endpoint: returns 202 immediately and calls back DAGFlow progress/result APIs.
	mux.HandleFunc("/api/tts/async", func(w http.ResponseWriter, r *http.Request) {
		taskID := r.Header.Get("X-Dagflow-Task-Id")
		subtaskID := r.Header.Get("X-Dagflow-Subtask-Id")
		callbackToken := r.Header.Get("X-Dagflow-Callback-Token")

		var in asyncTaskInput
		_ = json.NewDecoder(r.Body).Decode(&in)
		totalSec := in.DurationSec
		if totalSec <= 0 {
			totalSec = 8
		}
		jobID := fmt.Sprintf("tts-%d", time.Now().UnixNano())
		log.Printf("[mock-http] accepted async TTS job=%s task=%s subtask=%s durationSec=%d", jobID, taskID, subtaskID, totalSec)

		go runAsyncTTSCallback(engineHTTP, taskID, subtaskID, callbackToken, jobID, totalSec, in.Fail)

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"externalId": jobID,
			"accepted":   true,
		})
	})

	// Sync HTTP endpoint: publish notification.
	mux.HandleFunc("/api/notify", func(w http.ResponseWriter, r *http.Request) {
		var payload any
		_ = json.NewDecoder(r.Body).Decode(&payload)
		log.Printf("[mock-http] notify received: %v", payload)
		time.Sleep(400 * time.Millisecond)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"notified":  true,
			"channel":   "examples-webhook",
			"timestamp": time.Now().Format(time.RFC3339),
		})
	})

	srv := &http.Server{
		Addr:    listenAddr,
		Handler: mux,
	}

	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}()

	log.Printf("[mock-http] listening on http://%s (POST /api/tts/async, POST /api/notify)", listenAddr)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Printf("[mock-http] exited with error: %v", err)
	}
}

func runAsyncTTSCallback(engineHTTP, taskID, subtaskID, token, jobID string, totalSec int, shouldFail bool) {
	if subtaskID == "" || token == "" {
		log.Printf("[mock-http] missing callback headers, skip callback for job=%s", jobID)
		return
	}

	stages := []struct {
		pct int
		msg string
	}{
		{20, "文本分段与停顿分析..."},
		{50, "合成神经网络语音波形..."},
		{80, "对齐时间轴生成 SRT 字幕..."},
	}
	stepDur := time.Duration(totalSec) * time.Second / time.Duration(len(stages))
	if stepDur < 300*time.Millisecond {
		stepDur = 300 * time.Millisecond
	}

	client := &http.Client{Timeout: 5 * time.Second}

	for i, st := range stages {
		time.Sleep(stepDur)
		cancelled := postJSON(client, engineHTTP+"/api/v1/subtasks/progress", map[string]any{
			"task_id":        taskID,
			"subtask_id":     subtaskID,
			"callback_token": token,
			"progress":       st.pct,
			"has_progress":   true,
			"message":        st.msg,
		})
		if cancelled {
			log.Printf("[mock-http] TTS job=%s cancelled by engine", jobID)
			return
		}
		if shouldFail && i == 1 {
			postJSON(client, engineHTTP+"/api/v1/subtasks/result", map[string]any{
				"task_id":        taskID,
				"subtask_id":     subtaskID,
				"callback_token": token,
				"state":          "failed",
				"error":          "TTS synthesis failed (requested by input.fail=true)",
			})
			return
		}
	}

	outBytes, _ := json.Marshal(map[string]any{
		"jobId":       jobID,
		"audioTrack":  fmt.Sprintf("s3://local-tts/%s.wav", jobID),
		"subtitleSrt": fmt.Sprintf("s3://local-tts/%s.srt", jobID),
	})
	postJSON(client, engineHTTP+"/api/v1/subtasks/result", map[string]any{
		"task_id":        taskID,
		"subtask_id":     subtaskID,
		"callback_token": token,
		"state":          "succeeded",
		"output":         string(outBytes),
	})
	log.Printf("[mock-http] TTS job=%s reported succeeded", jobID)
}

func postJSON(client *http.Client, url string, body map[string]any) bool {
	data, err := json.Marshal(body)
	if err != nil {
		return false
	}
	resp, err := client.Post(url, "application/json", bytes.NewReader(data))
	if err != nil {
		log.Printf("[mock-http] callback POST %s failed: %v", url, err)
		return false
	}
	defer resp.Body.Close()

	var parsed struct {
		Data struct {
			Cancelled bool `json:"cancelled"`
		} `json:"data"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&parsed)
	return parsed.Data.Cancelled
}
