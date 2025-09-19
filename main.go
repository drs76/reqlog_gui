package main

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"encoding/xml"
	"flag"
	"fmt"
	"html/template"
	"io"
	"log"
	"net/http"
	"os"
	"strconv"
	"sync"

	"github.com/gorilla/websocket"
)

type RequestBody struct {
	Base64 string `json:"base64"`
}

type ResponseConfig struct {
	StatusCode int    `json:"statusCode"`
	Body       string `json:"body"`
}

type RequestLog struct {
	Method        string            `json:"method"`
	Path          string            `json:"path"`
	Headers       map[string]string `json:"headers"`
	Body          string            `json:"body"`
	Base64Decoded string            `json:"base64Decoded"`
}

var (
	responseConfig = ResponseConfig{
		StatusCode: http.StatusOK,
		Body:       "Request received",
	}
	configMutex sync.Mutex
	ip          = "0.0.0.0"
	port        = "8080"
	configFile  = "response_config.json"
	clients     = make(map[*websocket.Conn]bool)
	broadcast   = make(chan RequestLog)
	upgrader    = websocket.Upgrader{
		ReadBufferSize:  1024,
		WriteBufferSize: 1024,
		CheckOrigin:     func(r *http.Request) bool { return true },
	}
	tmpl *template.Template
)

func main() {
	flag.StringVar(&ip, "ip", ip, "IP to run the server on")
	flag.StringVar(&port, "port", port, "Port to run the server on")
	flag.Parse()

	logFile, err := os.OpenFile("decode.log", os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		log.Fatalf("Failed to open log file: %v", err)
	}
	defer logFile.Close()
	log.SetOutput(logFile)
	log.SetFlags(log.LstdFlags)

	loadResponseConfig()

	tmpl, err = template.ParseFiles("static/index.html")
	if err != nil {
		log.Fatalf("Failed to parse template: %v", err)
	}

	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		data := struct {
			IPAddress string
			Port      string
			Config    ResponseConfig
		}{
			IPAddress: ip,
			Port:      port,
			Config:    responseConfig,
		}
		if err := tmpl.Execute(w, data); err != nil {
			http.Error(w, "Failed to render template", http.StatusInternalServerError)
		}
	})
	http.Handle("/static/", http.StripPrefix("/static/", http.FileServer(http.Dir("static"))))
	http.HandleFunc("/decode", handleDecode)
	http.HandleFunc("/ws", handleWebSocket)
	http.HandleFunc("/config", handleConfig)
	http.HandleFunc("/beautify", handleBeautify)

	go broadcastLogs()

	addr := fmt.Sprintf("%s:%s", ip, port)
	log.Printf("Server starting on http://%s", addr)
	if err := http.ListenAndServe(addr, nil); err != nil {
		log.Fatalf("Server failed to start: %v", err)
	}
}

func handleDecode(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "Failed to read request body", http.StatusBadRequest)
		return
	}
	defer r.Body.Close()

	headers := make(map[string]string)
	for k, v := range r.Header {
		if len(v) > 0 {
			headers[k] = v[0]
		}
	}
	//headerJSON, _ := json.MarshalIndent(headers, "", "  ")

	var reqBody RequestBody
	var bodyDisplay string
	var base64Display string
	if len(body) > 0 {
		bodyDisplay = string(body)
		if err := json.Unmarshal(body, &reqBody); err == nil && reqBody.Base64 != "" {
			if decoded, err := base64.StdEncoding.DecodeString(reqBody.Base64); err == nil {
				log.Printf("Decoded base64: %s", string(decoded))
				base64Display = string(decoded)
			} else {
				base64Display = fmt.Sprintf("Base64 Decode Error: %v", err)
			}
		} else {
			base64Display = "(Empty)"
		}
	}

	logEntry := RequestLog{
		Method:        r.Method,
		Path:          r.URL.Path,
		Headers:       headers,
		Body:          bodyDisplay,
		Base64Decoded: base64Display,
	}
	broadcast <- logEntry

	configMutex.Lock()
	w.WriteHeader(responseConfig.StatusCode)
	w.Header().Set("Content-Type", "text/plain")
	w.Write([]byte(responseConfig.Body))
	configMutex.Unlock()
}

func handleWebSocket(w http.ResponseWriter, r *http.Request) {
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("WebSocket upgrade failed: %v", err)
		return
	}
	clients[conn] = true
	defer func() {
		delete(clients, conn)
		conn.Close()
	}()

	for {
		_, _, err := conn.ReadMessage()
		if err != nil {
			log.Printf("WebSocket read error: %v", err)
			break
		}
	}
}

func broadcastLogs() {
	for logEntry := range broadcast {
		message, err := json.Marshal(logEntry)
		if err != nil {
			log.Printf("Failed to marshal log entry: %v", err)
			continue
		}
		for client := range clients {
			err := client.WriteMessage(websocket.TextMessage, message)
			if err != nil {
				log.Printf("WebSocket write error: %v", err)
				client.Close()
				delete(clients, client)
			}
		}
	}
}

func handleConfig(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if err := r.ParseForm(); err != nil {
		http.Error(w, "Failed to parse form", http.StatusBadRequest)
		return
	}

	configMutex.Lock()
	defer configMutex.Unlock()

	statusCodeStr := r.FormValue("statusCode")
	body := r.FormValue("responseBody")

	if code, err := parseStatusCode(statusCodeStr); err == nil {
		responseConfig.StatusCode = code
	}
	responseConfig.Body = body
	saveResponseConfig()

	w.Header().Set("Content-Type", "text/html")
	data := struct {
		IPAddress string
		Port      string
		Config    ResponseConfig
	}{
		IPAddress: ip,
		Port:      port,
		Config:    responseConfig,
	}
	if err := tmpl.ExecuteTemplate(w, "config-form", data); err != nil {
		http.Error(w, "Failed to render template", http.StatusInternalServerError)
	}
}

func handleBeautify(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if err := r.ParseForm(); err != nil {
		http.Error(w, "Failed to parse form", http.StatusBadRequest)
		return
	}

	configMutex.Lock()
	defer configMutex.Unlock()

	body := r.FormValue("responseBody")

	formatted, err := beautifyContent(body)

	println(formatted)

	if err != nil {
		responseConfig.Body = fmt.Sprintf("Beautify Error: %v\nOriginal:\n%s", err, body)
	} else {
		responseConfig.Body = formatted
	}
	saveResponseConfig()

	w.Header().Set("Content-Type", "text/html")
	data := struct {
		IPAddress string
		Port      string
		Config    ResponseConfig
	}{
		IPAddress: ip,
		Port:      port,
		Config:    responseConfig,
	}
	if err := tmpl.ExecuteTemplate(w, "config-form", data); err != nil {
		http.Error(w, "Failed to render template", http.StatusInternalServerError)
	}
}

func beautifyContent(content string) (string, error) {
	var jsonData any
	if err := json.Unmarshal([]byte(content), &jsonData); err == nil {
		formatted, err := json.MarshalIndent(jsonData, "", "  ")
		if err == nil {
			return string(formatted), nil
		}
	}

	var xmlData any
	if err := xml.Unmarshal([]byte(content), &xmlData); err == nil {
		var b bytes.Buffer
		encoder := xml.NewEncoder(&b)
		encoder.Indent("", "  ")
		if err := encoder.Encode(xmlData); err == nil {
			return b.String(), nil
		}
	}

	return "", fmt.Errorf("content is neither valid JSON nor XML")
}

func loadResponseConfig() {
	file, err := os.Open(configFile)
	if err != nil {
		return
	}
	defer file.Close()

	decoder := json.NewDecoder(file)
	if err := decoder.Decode(&responseConfig); err != nil {
		log.Printf("Failed to load response config: %v", err)
	}
}

func saveResponseConfig() {
	file, err := os.Create(configFile)
	if err != nil {
		log.Printf("Failed to save response config: %v", err)
		return
	}
	defer file.Close()

	encoder := json.NewEncoder(file)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(responseConfig); err != nil {
		log.Printf("Failed to save response config: %v", err)
	}
}

func parseStatusCode(text string) (int, error) {
	code, err := strconv.Atoi(text)
	if err != nil || code < 100 || code > 599 {
		return 0, fmt.Errorf("invalid status code")
	}
	return code, nil
}
