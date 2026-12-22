package main

import (
	"archive/zip"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	amqp "github.com/rabbitmq/amqp091-go"
)

type VideoRequest struct {
	VideoPath string `json:"video_path"`
	OutputDir string `json:"output_dir"`
}

type ProcessingResult struct {
	Success    bool     `json:"success"`
	Message    string   `json:"message"`
	ZipPath    string   `json:"zip_path,omitempty"`
	FrameCount int      `json:"frame_count,omitempty"`
	Images     []string `json:"images,omitempty"`
	JobID      string   `json:"job_id,omitempty"`
	Status     string   `json:"status,omitempty"`
}

type VideoJob struct {
	JobID     string `json:"job_id"`
	VideoPath string `json:"video_path"`
}

type BatchUploadResult struct {
	Success bool               `json:"success"`
	Message string             `json:"message"`
	Jobs    []ProcessingResult `json:"jobs"`
}

type JobStatus struct {
	JobID      string `json:"job_id"`
	Status     string `json:"status"`
	Message    string `json:"message"`
	ZipPath    string `json:"zip_path,omitempty"`
	FrameCount int    `json:"frame_count,omitempty"`
	UpdatedAt  string `json:"updated_at"`
}

func main() {
	createDirs()

	if os.Getenv("APP_MODE") == "worker" {
		runWorker()
		return
	}

	r := gin.Default()

	r.Use(func(c *gin.Context) {
		c.Header("Access-Control-Allow-Origin", "*")
		c.Header("Access-Control-Allow-Methods", "POST, GET, OPTIONS")
		c.Header("Access-Control-Allow-Headers", "Content-Type")

		if c.Request.Method == "OPTIONS" {
			c.AbortWithStatus(204)
			return
		}

		c.Next()
	})

	r.Static("/uploads", "./uploads")
	r.Static("/outputs", "./outputs")

	r.GET("/", func(c *gin.Context) {
		c.Header("Content-Type", "text/html")
		c.String(200, getHTMLForm())
	})

	r.GET("/download/:filename", handleDownload)

	r.GET("/api/status", handleStatus)

	r.GET("/api/jobs/:job_id", handleJobStatus)

	publisher, err := newRabbitPublisher()
	if err != nil {
		log.Printf("Aviso: RabbitMQ indisponivel: %v", err)
		publisher = nil
	}
	r.POST("/upload", func(c *gin.Context) {
		handleVideoUpload(c, publisher)
	})

	fmt.Println("🎬 Servidor iniciado na porta 8080")
	fmt.Println("📂 Acesse: http://localhost:8080")

	log.Fatal(r.Run(":8080"))
}

func createDirs() {
	dirs := []string{"uploads", "outputs", "temp", "outputs/status"}
	for _, dir := range dirs {
		os.MkdirAll(dir, 0755)
	}
}

type RabbitPublisher struct {
	connection *amqp.Connection
	channel    *amqp.Channel
}

const videoQueueName = "video.processing"

func rabbitURL() string {
	if url := os.Getenv("RABBITMQ_URL"); url != "" {
		return url
	}
	return "amqp://guest:guest@localhost:5672/"
}

func newRabbitPublisher() (*RabbitPublisher, error) {
	var lastErr error
	for attempt := 1; attempt <= 30; attempt++ {
		connection, err := amqp.Dial(rabbitURL())
		if err == nil {
			channel, err := connection.Channel()
			if err == nil {
				_, err = channel.QueueDeclare(videoQueueName, true, false, false, false, nil)
				if err == nil {
					return &RabbitPublisher{connection: connection, channel: channel}, nil
				}
				channel.Close()
			}
			connection.Close()
			lastErr = err
		} else {
			lastErr = err
		}
		log.Printf("RabbitMQ ainda indisponível (tentativa %d/30): %v", attempt, lastErr)
		time.Sleep(time.Second)
	}
	return nil, lastErr
}

func (publisher *RabbitPublisher) Publish(job VideoJob) error {
	body, err := json.Marshal(job)
	if err != nil {
		return err
	}

	return publisher.channel.Publish(
		"",
		videoQueueName,
		false,
		false,
		amqp.Publishing{
			ContentType:  "application/json",
			DeliveryMode: amqp.Persistent,
			Body:         body,
		},
	)
}

func runWorker() {
	var connection *amqp.Connection
	var err error
	for attempt := 1; attempt <= 30; attempt++ {
		connection, err = amqp.Dial(rabbitURL())
		if err == nil {
			break
		}
		log.Printf("RabbitMQ ainda indisponível (tentativa %d/30): %v", attempt, err)
		time.Sleep(time.Second)
	}
	if err != nil {
		log.Fatalf("Erro ao conectar ao RabbitMQ após 30 tentativas: %v", err)
	}
	defer connection.Close()

	channel, err := connection.Channel()
	if err != nil {
		log.Fatalf("Erro ao abrir canal RabbitMQ: %v", err)
	}
	defer channel.Close()

	_, err = channel.QueueDeclare(videoQueueName, true, false, false, false, nil)
	if err != nil {
		log.Fatalf("Erro ao declarar fila: %v", err)
	}
	if err := channel.Qos(1, 0, false); err != nil {
		log.Fatalf("Erro ao configurar QoS: %v", err)
	}

	deliveries, err := channel.Consume(videoQueueName, "", false, false, false, false, nil)
	if err != nil {
		log.Fatalf("Erro ao iniciar consumidor: %v", err)
	}

	log.Println("Video Worker iniciado; aguardando jobs...")
	for delivery := range deliveries {
		var job VideoJob
		if err := json.Unmarshal(delivery.Body, &job); err != nil {
			log.Printf("Job invalido: %v", err)
			delivery.Nack(false, false)
			continue
		}

		log.Printf("Processando job %s: %s", job.JobID, job.VideoPath)
		writeJobStatus(JobStatus{
			JobID: job.JobID, Status: "processing",
			Message: "Processando vídeo...", UpdatedAt: time.Now().Format(time.RFC3339),
		})

		result := processVideo(job.VideoPath, job.JobID)
		os.Remove(job.VideoPath)

		status := JobStatus{
			JobID: job.JobID, Status: "completed",
			Message: result.Message, ZipPath: result.ZipPath,
			FrameCount: result.FrameCount, UpdatedAt: time.Now().Format(time.RFC3339),
		}
		if !result.Success {
			status.Status = "failed"
		}
		writeJobStatus(status)

		delivery.Ack(false)
	}
}

func writeJobStatus(status JobStatus) {
	statusPath := filepath.Join("outputs", "status", status.JobID+".json")
	body, err := json.Marshal(status)
	if err != nil {
		log.Printf("Erro ao serializar status do job %s: %v", status.JobID, err)
		return
	}
	if err := os.WriteFile(statusPath, body, 0644); err != nil {
		log.Printf("Erro ao salvar status do job %s: %v", status.JobID, err)
	}
}

func handleJobStatus(c *gin.Context) {
	jobID := c.Param("job_id")
	statusPath := filepath.Join("outputs", "status", jobID+".json")
	body, err := os.ReadFile(statusPath)
	if os.IsNotExist(err) {
		c.JSON(404, gin.H{"error": "Job não encontrado"})
		return
	}
	if err != nil {
		c.JSON(500, gin.H{"error": "Erro ao consultar status do job"})
		return
	}

	var status JobStatus
	if err := json.Unmarshal(body, &status); err != nil {
		c.JSON(500, gin.H{"error": "Erro ao ler status do job"})
		return
	}
	c.JSON(200, status)
}

func handleVideoUpload(c *gin.Context, publisher *RabbitPublisher) {
	if err := c.Request.ParseMultipartForm(1024 << 20); err != nil {
		c.JSON(400, BatchUploadResult{
			Success: false,
			Message: "Erro ao receber arquivos: " + err.Error(),
		})
		return
	}

	headers := c.Request.MultipartForm.File["video"]
	if len(headers) == 0 {
		c.JSON(400, BatchUploadResult{
			Success: false,
			Message: "Nenhum vídeo foi enviado",
		})
		return
	}

	results := make([]ProcessingResult, 0, len(headers))
	for _, header := range headers {
		if !isValidVideoFile(header.Filename) {
			results = append(results, ProcessingResult{
				Success: false,
				Status:  "failed",
				Message: header.Filename + ": formato não suportado",
			})
			continue
		}

		file, err := header.Open()
		if err != nil {
			results = append(results, ProcessingResult{
				Success: false,
				Status:  "failed",
				Message: header.Filename + ": erro ao abrir arquivo: " + err.Error(),
			})
			continue
		}

		timestamp := time.Now().Format("20060102_150405")
		jobID := fmt.Sprintf("job_%d", time.Now().UnixNano())
		videoPath := filepath.Join("uploads", fmt.Sprintf("%s_%s", timestamp, header.Filename))

		out, err := os.Create(videoPath)
		if err != nil {
			file.Close()
			results = append(results, ProcessingResult{
				Success: false,
				Status:  "failed",
				JobID:   jobID,
				Message: header.Filename + ": erro ao salvar arquivo: " + err.Error(),
			})
			continue
		}

		_, copyErr := io.Copy(out, file)
		file.Close()
		closeErr := out.Close()
		if copyErr != nil || closeErr != nil {
			os.Remove(videoPath)
			message := copyErr
			if message == nil {
				message = closeErr
			}
			results = append(results, ProcessingResult{
				Success: false,
				Status:  "failed",
				JobID:   jobID,
				Message: header.Filename + ": erro ao salvar arquivo: " + message.Error(),
			})
			continue
		}

		if publisher == nil {
			os.Remove(videoPath)
			results = append(results, ProcessingResult{
				Success: false,
				Status:  "failed",
				JobID:   jobID,
				Message: header.Filename + ": RabbitMQ indisponível",
			})
			continue
		}

		job := VideoJob{JobID: jobID, VideoPath: videoPath}
		if err := publisher.Publish(job); err != nil {
			os.Remove(videoPath)
			results = append(results, ProcessingResult{
				Success: false,
				Status:  "failed",
				JobID:   jobID,
				Message: header.Filename + ": erro ao enviar para RabbitMQ: " + err.Error(),
			})
			continue
		}

		writeJobStatus(JobStatus{
			JobID: jobID, Status: "queued",
			Message:   header.Filename + ": aguardando processamento",
			UpdatedAt: time.Now().Format(time.RFC3339),
		})
		results = append(results, ProcessingResult{
			Success: true,
			Status:  "queued",
			JobID:   jobID,
			Message: header.Filename + ": recebido e enviado para processamento",
		})
	}

	queuedCount := 0
	for _, result := range results {
		if result.Success {
			queuedCount++
		}
	}

	c.JSON(202, BatchUploadResult{
		Success: queuedCount > 0,
		Message: fmt.Sprintf("%d de %d vídeos enviados para processamento", queuedCount, len(headers)),
		Jobs:    results,
	})
}

func processVideo(videoPath, timestamp string) ProcessingResult {
	fmt.Printf("Iniciando processamento: %s\n", videoPath)

	tempDir := filepath.Join("temp", timestamp)
	os.MkdirAll(tempDir, 0755)
	defer os.RemoveAll(tempDir)

	framePattern := filepath.Join(tempDir, "frame_%04d.png")

	cmd := exec.Command("ffmpeg",
		"-i", videoPath,
		"-vf", "fps=1",
		"-y",
		framePattern,
	)

	output, err := cmd.CombinedOutput()
	if err != nil {
		return ProcessingResult{
			Success: false,
			Message: fmt.Sprintf("Erro no ffmpeg: %s\nOutput: %s", err.Error(), string(output)),
		}
	}

	frames, err := filepath.Glob(filepath.Join(tempDir, "*.png"))
	if err != nil || len(frames) == 0 {
		return ProcessingResult{
			Success: false,
			Message: "Nenhum frame foi extraído do vídeo",
		}
	}

	fmt.Printf("📸 Extraídos %d frames\n", len(frames))

	zipFilename := fmt.Sprintf("frames_%s.zip", timestamp)
	zipPath := filepath.Join("outputs", zipFilename)

	err = createZipFile(frames, zipPath)
	if err != nil {
		return ProcessingResult{
			Success: false,
			Message: "Erro ao criar arquivo ZIP: " + err.Error(),
		}
	}

	fmt.Printf("✅ ZIP criado: %s\n", zipPath)

	imageNames := make([]string, len(frames))
	for i, frame := range frames {
		imageNames[i] = filepath.Base(frame)
	}

	return ProcessingResult{
		Success:    true,
		Message:    fmt.Sprintf("Processamento concluído! %d frames extraídos.", len(frames)),
		ZipPath:    zipFilename,
		FrameCount: len(frames),
		Images:     imageNames,
	}
}

func createZipFile(files []string, zipPath string) error {
	zipFile, err := os.Create(zipPath)
	if err != nil {
		return err
	}
	defer zipFile.Close()

	zipWriter := zip.NewWriter(zipFile)
	defer zipWriter.Close()

	for _, file := range files {
		err := addFileToZip(zipWriter, file)
		if err != nil {
			return err
		}
	}

	return nil
}

func addFileToZip(zipWriter *zip.Writer, filename string) error {
	file, err := os.Open(filename)
	if err != nil {
		return err
	}
	defer file.Close()

	info, err := file.Stat()
	if err != nil {
		return err
	}

	header, err := zip.FileInfoHeader(info)
	if err != nil {
		return err
	}

	header.Name = filepath.Base(filename)
	header.Method = zip.Deflate

	writer, err := zipWriter.CreateHeader(header)
	if err != nil {
		return err
	}

	_, err = io.Copy(writer, file)
	return err
}

func handleDownload(c *gin.Context) {
	filename := c.Param("filename")
	filePath := filepath.Join("outputs", filename)

	if _, err := os.Stat(filePath); os.IsNotExist(err) {
		c.JSON(404, gin.H{"error": "Arquivo não encontrado"})
		return
	}

	c.Header("Content-Description", "File Transfer")
	c.Header("Content-Transfer-Encoding", "binary")
	c.Header("Content-Disposition", "attachment; filename="+filename)
	c.Header("Content-Type", "application/zip")

	c.File(filePath)
}

func handleStatus(c *gin.Context) {
	files, err := filepath.Glob(filepath.Join("outputs", "*.zip"))
	if err != nil {
		c.JSON(500, gin.H{"error": "Erro ao listar arquivos"})
		return
	}

	var results []map[string]interface{}
	for _, file := range files {
		info, err := os.Stat(file)
		if err != nil {
			continue
		}

		results = append(results, map[string]interface{}{
			"filename":     filepath.Base(file),
			"size":         info.Size(),
			"created_at":   info.ModTime().Format("2006-01-02 15:04:05"),
			"download_url": "/download/" + filepath.Base(file),
		})
	}

	c.JSON(200, gin.H{
		"files": results,
		"total": len(results),
	})
}

func isValidVideoFile(filename string) bool {
	ext := strings.ToLower(filepath.Ext(filename))
	validExts := []string{".mp4", ".avi", ".mov", ".mkv", ".wmv", ".flv", ".webm"}

	for _, validExt := range validExts {
		if ext == validExt {
			return true
		}
	}
	return false
}

func getHTMLForm() string {
	return `
<!DOCTYPE html>
<html lang="pt-BR">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>FIAP X - Processador de Vídeos</title>
    <style>
        body { 
            font-family: Arial, sans-serif; 
            max-width: 800px; 
            margin: 50px auto; 
            padding: 20px;
            background-color: #f5f5f5;
        }
        .container {
            background: white;
            padding: 30px;
            border-radius: 10px;
            box-shadow: 0 2px 10px rgba(0,0,0,0.1);
        }
        h1 { 
            color: #333; 
            text-align: center;
            margin-bottom: 30px;
        }
        .upload-form {
            border: 2px dashed #ddd;
            padding: 30px;
            text-align: center;
            border-radius: 10px;
            margin: 20px 0;
        }
        input[type="file"] {
            margin: 20px 0;
            padding: 10px;
        }
        button {
            background: #007bff;
            color: white;
            padding: 12px 30px;
            border: none;
            border-radius: 5px;
            cursor: pointer;
            font-size: 16px;
        }
        button:hover { background: #0056b3; }
        .result {
            margin-top: 20px;
            padding: 15px;
            border-radius: 5px;
            display: none;
        }
        .success { background: #d4edda; color: #155724; border: 1px solid #c3e6cb; }
        .error { background: #f8d7da; color: #721c24; border: 1px solid #f5c6cb; }
        .loading { 
            text-align: center; 
            display: none;
            margin: 20px 0;
        }
        .files-list {
            margin-top: 30px;
        }
        .file-item {
            background: #f8f9fa;
            padding: 10px;
            margin: 5px 0;
            border-radius: 5px;
            display: flex;
            justify-content: space-between;
            align-items: center;
        }
        .download-btn {
            background: #28a745;
            color: white;
            padding: 5px 15px;
            text-decoration: none;
            border-radius: 3px;
            font-size: 14px;
        }
        .download-btn:hover { background: #218838; }
    </style>
</head>
<body>
    <div class="container">
        <h1>🎬 FIAP X - Processador de Vídeos</h1>
        <p style="text-align: center; color: #666;">
            Faça upload de vários vídeos e receba um ZIP com os frames de cada vídeo!
        </p>
        
        <form id="uploadForm" class="upload-form">
            <p><strong>Selecione um ou mais vídeos:</strong></p>
            <input type="file" id="videoFile" accept="video/*" multiple required>
            <br>
            <button type="submit">🚀 Processar Vídeos</button>
        </form>
        
        <div class="loading" id="loading">
            <p>⏳ Processando vídeo... Isso pode levar alguns minutos.</p>
        </div>
        
        <div class="result" id="result"></div>
        
        <div class="files-list">
            <h3>📁 Arquivos Processados:</h3>
            <div id="filesList">Carregando...</div>
        </div>
    </div>

    <script>
        document.getElementById('uploadForm').addEventListener('submit', async function(e) {
            e.preventDefault();
            
            const fileInput = document.getElementById('videoFile');
            const files = Array.from(fileInput.files);
            
            if (files.length === 0) {
                showResult('Selecione pelo menos um arquivo de vídeo!', 'error');
                return;
            }
            
            const formData = new FormData();
            files.forEach(file => formData.append('video', file));
            
            showLoading(true);
            hideResult();
            
            try {
                const response = await fetch('/upload', {
                    method: 'POST',
                    body: formData
                });
                
                const result = await response.json();
                
                if (result.jobs && result.jobs.length > 0) {
                    showResult(result.message, 'loading');
                    pollJobs(result.jobs);
                } else {
                    showResult('Erro: ' + result.message, 'error');
                }
            } catch (error) {
                showResult('Erro de conexão: ' + error.message, 'error');
            } finally {
                showLoading(false);
            }
        });
        
        function showResult(message, type) {
            const result = document.getElementById('result');
            result.innerHTML = message;
            result.className = 'result ' + type;
            result.style.display = 'block';
        }
        
        function hideResult() {
            document.getElementById('result').style.display = 'none';
        }
        
        function showLoading(show) {
            document.getElementById('loading').style.display = show ? 'block' : 'none';
        }

        async function pollJobs(jobs) {
            const state = jobs.map(job => ({
                jobId: job.job_id,
                success: job.success,
                message: job.message
            }));
            const active = state.filter(job => job.jobId);

            if (active.length === 0) {
                showResult(
                    state.map(job => 'Erro: ' + job.message).join('<br>'),
                    'error'
                );
                return;
            }

            for (let attempt = 0; attempt < 600; attempt++) {
                let pending = 0;
                const lines = [];

                for (const job of active) {
                    try {
                        const response = await fetch('/api/jobs/' + encodeURIComponent(job.jobId));
                        if (response.ok) {
                            const status = await response.json();
                            if (status.status === 'completed') {
                                lines.push(
                                    status.message +
                                    ' <a href="/download/' + status.zip_path + '" class="download-btn">⬇️ ZIP</a>'
                                );
                            } else if (status.status === 'failed') {
                                lines.push('Erro: ' + status.message);
                            } else {
                                pending++;
                                lines.push('⏳ ' + status.message);
                            }
                        } else {
                            pending++;
                            lines.push('⏳ Aguardando status do processamento');
                        }
                    } catch (error) {
                        pending++;
                        lines.push('Erro ao consultar status: ' + error.message);
                    }
                }

                const failedJobs = state.filter(job => !job.jobId);
                failedJobs.forEach(job => lines.push('Erro: ' + job.message));
                showResult(lines.join('<br><br>'), pending > 0 ? 'loading' : 'success');

                if (pending === 0) {
                    loadFilesList();
                    return;
                }
                await new Promise(resolve => setTimeout(resolve, 2000));
            }
            showResult('O processamento está demorando mais que o esperado.', 'error');
        }

        async function pollJob(jobId) {
            for (let attempt = 0; attempt < 600; attempt++) {
                try {
                    const response = await fetch('/api/jobs/' + encodeURIComponent(jobId));
                    if (response.ok) {
                        const status = await response.json();
                        if (status.status === 'completed') {
                            showResult(
                                status.message +
                                '<br><br><a href="/download/' + status.zip_path + '" class="download-btn">⬇️ Download ZIP</a>',
                                'success'
                            );
                            loadFilesList();
                            return;
                        }
                        if (status.status === 'failed') {
                            showResult('Erro: ' + status.message, 'error');
                            return;
                        }
                        showResult('⏳ Status: ' + status.status + ' — ' + status.message, 'loading');
                    }
                } catch (error) {
                    showResult('Erro ao consultar processamento: ' + error.message, 'error');
                    return;
                }
                await new Promise(resolve => setTimeout(resolve, 2000));
            }
            showResult('O processamento está demorando mais que o esperado.', 'error');
        }
        
        async function loadFilesList() {
            try {
                const response = await fetch('/api/status');
                const data = await response.json();
                
                const filesList = document.getElementById('filesList');
                
                if (data.files && data.files.length > 0) {
                    filesList.innerHTML = data.files.map(file => 
                        '<div class="file-item">' +
                        '<span>' + file.filename + ' (' + formatFileSize(file.size) + ') - ' + file.created_at + '</span>' +
                        '<a href="' + file.download_url + '" class="download-btn">⬇️ Download</a>' +
                        '</div>'
                    ).join('');
                } else {
                    filesList.innerHTML = '<p>Nenhum arquivo processado ainda.</p>';
                }
            } catch (error) {
                document.getElementById('filesList').innerHTML = '<p>Erro ao carregar arquivos.</p>';
            }
        }
        
        function formatFileSize(bytes) {
            if (bytes === 0) return '0 Bytes';
            const k = 1024;
            const sizes = ['Bytes', 'KB', 'MB', 'GB'];
            const i = Math.floor(Math.log(bytes) / Math.log(k));
            return parseFloat((bytes / Math.pow(k, i)).toFixed(2)) + ' ' + sizes[i];
        }
        
        // Carregar lista de arquivos ao inicializar
        loadFilesList();
    </script>
</body>
</html>`
}
