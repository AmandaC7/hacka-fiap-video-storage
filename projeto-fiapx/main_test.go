package main

import (
	"archive/zip"
	"bytes"
	"encoding/json"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
)

func TestIsValidVideoFile(t *testing.T) {
	tests := []struct {
		name     string
		filename string
		want     bool
	}{
		{name: "mp4", filename: "video.mp4", want: true},
		{name: "uppercase extension", filename: "video.MKV", want: true},
		{name: "webm", filename: "video.webm", want: true},
		{name: "unsupported extension", filename: "video.txt", want: false},
		{name: "missing extension", filename: "video", want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := isValidVideoFile(tt.filename); got != tt.want {
				t.Fatalf("isValidVideoFile(%q) = %v, want %v", tt.filename, got, tt.want)
			}
		})
	}
}

func TestCreateZipFile(t *testing.T) {
	tempDir := t.TempDir()
	sourcePath := filepath.Join(tempDir, "frame_0001.png")
	if err := os.WriteFile(sourcePath, []byte("frame-content"), 0644); err != nil {
		t.Fatalf("write source: %v", err)
	}

	zipPath := filepath.Join(tempDir, "frames.zip")
	if err := createZipFile([]string{sourcePath}, zipPath); err != nil {
		t.Fatalf("createZipFile() error = %v", err)
	}

	reader, err := zip.OpenReader(zipPath)
	if err != nil {
		t.Fatalf("open zip: %v", err)
	}
	defer reader.Close()

	if len(reader.File) != 1 {
		t.Fatalf("zip contains %d files, want 1", len(reader.File))
	}
	if reader.File[0].Name != "frame_0001.png" {
		t.Fatalf("zip entry = %q, want frame_0001.png", reader.File[0].Name)
	}

	entry, err := reader.File[0].Open()
	if err != nil {
		t.Fatalf("open zip entry: %v", err)
	}
	defer entry.Close()

	content, err := io.ReadAll(entry)
	if err != nil {
		t.Fatalf("read zip entry: %v", err)
	}
	if string(content) != "frame-content" {
		t.Fatalf("zip content = %q, want frame-content", content)
	}
}

func TestWriteAndReadJobStatus(t *testing.T) {
	tempDir := t.TempDir()
	changeWorkingDirectory(t, tempDir)
	os.MkdirAll(filepath.Join("outputs", "status"), 0755)

	want := JobStatus{
		JobID:      "job_test",
		Status:     "completed",
		Message:    "done",
		ZipPath:    "frames_job_test.zip",
		FrameCount: 3,
		UpdatedAt:  "2026-12-21T23:00:00Z",
	}
	writeJobStatus(want)

	gin.SetMode(gin.TestMode)
	recorder := httptest.NewRecorder()
	context, _ := gin.CreateTestContext(recorder)
	context.Params = gin.Params{{Key: "job_id", Value: "job_test"}}
	context.Request = httptest.NewRequest(http.MethodGet, "/api/jobs/job_test", nil)

	handleJobStatus(context)

	if recorder.Code != http.StatusOK {
		t.Fatalf("status code = %d, want %d", recorder.Code, http.StatusOK)
	}

	var got JobStatus
	if err := json.Unmarshal(recorder.Body.Bytes(), &got); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if got != want {
		t.Fatalf("job status = %+v, want %+v", got, want)
	}
}

func TestHandleJobStatusNotFound(t *testing.T) {
	tempDir := t.TempDir()
	changeWorkingDirectory(t, tempDir)
	os.MkdirAll(filepath.Join("outputs", "status"), 0755)

	gin.SetMode(gin.TestMode)
	recorder := httptest.NewRecorder()
	context, _ := gin.CreateTestContext(recorder)
	context.Params = gin.Params{{Key: "job_id", Value: "missing"}}
	context.Request = httptest.NewRequest(http.MethodGet, "/api/jobs/missing", nil)

	handleJobStatus(context)

	if recorder.Code != http.StatusNotFound {
		t.Fatalf("status code = %d, want %d", recorder.Code, http.StatusNotFound)
	}
}

func TestHandleStatusListsZipFiles(t *testing.T) {
	tempDir := t.TempDir()
	changeWorkingDirectory(t, tempDir)
	os.MkdirAll("outputs", 0755)
	if err := os.WriteFile(filepath.Join("outputs", "frames_test.zip"), []byte("zip"), 0644); err != nil {
		t.Fatalf("write zip: %v", err)
	}

	gin.SetMode(gin.TestMode)
	recorder := httptest.NewRecorder()
	context, _ := gin.CreateTestContext(recorder)
	context.Request = httptest.NewRequest(http.MethodGet, "/api/status", nil)

	handleStatus(context)

	if recorder.Code != http.StatusOK {
		t.Fatalf("status code = %d, want %d", recorder.Code, http.StatusOK)
	}

	var response struct {
		Files []map[string]interface{} `json:"files"`
		Total int                      `json:"total"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if response.Total != 1 || len(response.Files) != 1 {
		t.Fatalf("response = %+v, want one zip file", response)
	}
	if response.Files[0]["filename"] != "frames_test.zip" {
		t.Fatalf("filename = %v, want frames_test.zip", response.Files[0]["filename"])
	}
}

func TestHandleVideoUploadMultipleFiles(t *testing.T) {
	tempDir := t.TempDir()
	changeWorkingDirectory(t, tempDir)
	os.MkdirAll("uploads", 0755)
	os.MkdirAll(filepath.Join("outputs", "status"), 0755)

	var body bytes.Buffer
	writer := multipart.NewWriter(&body)
	addMultipartFile(t, writer, "video", "first.mp4", "video-one")
	addMultipartFile(t, writer, "video", "second.MKV", "video-two")
	addMultipartFile(t, writer, "video", "invalid.txt", "not-video")
	if err := writer.Close(); err != nil {
		t.Fatalf("close multipart writer: %v", err)
	}

	gin.SetMode(gin.TestMode)
	recorder := httptest.NewRecorder()
	context, _ := gin.CreateTestContext(recorder)
	context.Request = httptest.NewRequest(http.MethodPost, "/upload", &body)
	context.Request.Header.Set("Content-Type", writer.FormDataContentType())

	handleVideoUpload(context, nil)

	if recorder.Code != http.StatusAccepted {
		t.Fatalf("status code = %d, want %d", recorder.Code, http.StatusAccepted)
	}

	var response BatchUploadResult
	if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if len(response.Jobs) != 3 {
		t.Fatalf("jobs = %d, want 3", len(response.Jobs))
	}
	if response.Jobs[0].Success {
		t.Fatal("valid video should be rejected when RabbitMQ is unavailable")
	}
	if response.Jobs[1].Success {
		t.Fatal("valid video should be rejected when RabbitMQ is unavailable")
	}
	if response.Jobs[2].Success {
		t.Fatal("text file should not be accepted")
	}
	if !strings.Contains(response.Jobs[2].Message, "formato não suportado") {
		t.Fatalf("invalid file message = %q", response.Jobs[2].Message)
	}
}

func TestHandleVideoUploadWithoutFiles(t *testing.T) {
	var body bytes.Buffer
	writer := multipart.NewWriter(&body)
	if err := writer.Close(); err != nil {
		t.Fatalf("close multipart writer: %v", err)
	}

	gin.SetMode(gin.TestMode)
	recorder := httptest.NewRecorder()
	context, _ := gin.CreateTestContext(recorder)
	context.Request = httptest.NewRequest(http.MethodPost, "/upload", &body)
	context.Request.Header.Set("Content-Type", writer.FormDataContentType())

	handleVideoUpload(context, nil)

	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("status code = %d, want %d", recorder.Code, http.StatusBadRequest)
	}
}

func TestGetHTMLFormSupportsMultipleFiles(t *testing.T) {
	html := getHTMLForm()
	if !strings.Contains(html, `type="file"`) || !strings.Contains(html, `multiple`) {
		t.Fatal("HTML form should support multiple file selection")
	}
	if !strings.Contains(html, `formData.append('video', file)`) {
		t.Fatal("HTML form should append each selected video")
	}
}

func addMultipartFile(t *testing.T, writer *multipart.Writer, fieldName, filename, content string) {
	t.Helper()
	part, err := writer.CreateFormFile(fieldName, filename)
	if err != nil {
		t.Fatalf("create multipart file: %v", err)
	}
	if _, err := part.Write([]byte(content)); err != nil {
		t.Fatalf("write multipart file: %v", err)
	}
}

func changeWorkingDirectory(t *testing.T, dir string) {
	t.Helper()
	previous, err := os.Getwd()
	if err != nil {
		t.Fatalf("get working directory: %v", err)
	}
	if err := os.Chdir(dir); err != nil {
		t.Fatalf("change working directory: %v", err)
	}
	t.Cleanup(func() {
		if err := os.Chdir(previous); err != nil {
			t.Errorf("restore working directory: %v", err)
		}
	})
}
