package main

import (
	"bufio"
	"crypto/rand"
	"crypto/sha1"
	_ "embed"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"
)

//go:embed index.html
var indexHTML string

var (
	roomCode   string
	serverPort = "8080"
	clients    = make(map[string]*Client)
	clientsMu  sync.RWMutex
	longTexts  = make(map[string]string)
	textsMu    sync.RWMutex
	filePipes  = make(map[string]*FileRelay)
	pipesMu    sync.Mutex
)

type Client struct {
	ID     string
	Name   string
	Device string
	Conn   net.Conn
	Writer *bufio.Writer
	Mu     sync.Mutex
}

type FileRelay struct {
	ID       string
	SenderID string
	TargetID string
	FileName string
	FileSize int64
	Reader   *io.PipeReader
	Writer   *io.PipeWriter
	Ready    chan struct{}
}

type Message struct {
	Type     string   `json:"type"`
	FromID   string   `json:"fromId,omitempty"`
	FromName string   `json:"fromName,omitempty"`
	Device   string   `json:"device,omitempty"`
	TargetID string   `json:"targetId,omitempty"`
	Content  string   `json:"content,omitempty"`
	TextID   string   `json:"textId,omitempty"`
	FileID   string   `json:"fileId,omitempty"`
	FileName string   `json:"fileName,omitempty"`
	FileSize int64    `json:"fileSize,omitempty"`
	Users    []UserVO `json:"users,omitempty"`
	URL      string   `json:"url,omitempty"`
}

type UserVO struct {
	ID     string `json:"id"`
	Name   string `json:"name"`
	Device string `json:"device"`
}

func main() {
	fmt.Println("=== 局域網極速傳書 (零落盤/百萬字版) ===")
	fmt.Print("請設定房間訪問碼 (直接按 Enter 代表無密碼): ")
	reader := bufio.NewReader(os.Stdin)
	input, _ := reader.ReadString('\n')
	roomCode = strings.TrimSpace(input)

	ip := getLocalIP()
	joinURL := fmt.Sprintf("http://%s:%s/", ip, serverPort)
	if roomCode != "" {
		joinURL += "?code=" + roomCode
	}

	http.HandleFunc("/", authMiddleware(handleIndex))
	http.HandleFunc("/ws", authMiddleware(handleWS))
	http.HandleFunc("/text", authMiddleware(handleText))
	http.HandleFunc("/file/offer", authMiddleware(handleFileOffer))
	http.HandleFunc("/file/push", authMiddleware(handleFilePush))
	http.HandleFunc("/file/pull", authMiddleware(handleFilePull))
	http.HandleFunc("/info", func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(map[string]string{"url": joinURL, "code": roomCode})
	})

	fmt.Printf("\n服務已啟動！\n大廳網址: %s\n", joinURL)
	fmt.Println("請在瀏覽器開啟上述網址，或直接掃描網頁上的二維碼加入。")
	if err := http.ListenAndServe(":"+serverPort, nil); err != nil {
		fmt.Println("啟動失敗:", err)
	}
}

func authMiddleware(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if roomCode == "" {
			next(w, r)
			return
		}
		code := r.URL.Query().Get("code")
		if code == "" {
			if c, err := r.Cookie("room_code"); err == nil {
				code = c.Value
			}
		}
		if code != roomCode {
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			w.WriteHeader(http.StatusUnauthorized)
			w.Write([]byte(`<div style="font-family:sans-serif;text-align:center;margin-top:20vh;"><h3>🔒 需要房間訪問碼</h3><input id="c" placeholder="輸入訪問碼"><button onclick="location.href='/?code='+document.getElementById('c').value">進入</button></div>`))
			return
		}
		http.SetCookie(w, &http.Cookie{Name: "room_code", Value: roomCode, Path: "/"})
		next(w, r)
	}
}

func handleIndex(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Write([]byte(indexHTML))
}

func handleText(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodPost {
		body, err := io.ReadAll(io.LimitReader(r.Body, 15*1024*1024)) // 最大支援約500萬字
		if err != nil {
			http.Error(w, "讀取失敗", 400)
			return
		}
		id := randID()
		textsMu.Lock()
		longTexts[id] = string(body)
		textsMu.Unlock()
		time.AfterFunc(2*time.Hour, func() {
			textsMu.Lock()
			delete(longTexts, id)
			textsMu.Unlock()
		})
		json.NewEncoder(w).Encode(map[string]string{"id": id})
		return
	}
	id := r.URL.Query().Get("id")
	textsMu.RLock()
	txt, ok := longTexts[id]
	textsMu.RUnlock()
	if !ok {
		http.Error(w, "文本已過期或不存在", 404)
		return
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Write([]byte(txt))
}

func handleFileOffer(w http.ResponseWriter, r *http.Request) {
	var msg Message
	if err := json.NewDecoder(r.Body).Decode(&msg); err != nil {
		http.Error(w, "參數錯誤", 400)
		return
	}
	fid := randID()
	pr, pw := io.Pipe()
	relay := &FileRelay{
		ID:       fid,
		SenderID: msg.FromID,
		TargetID: msg.TargetID,
		FileName: msg.FileName,
		FileSize: msg.FileSize,
		Reader:   pr,
		Writer:   pw,
		Ready:    make(chan struct{}),
	}
	pipesMu.Lock()
	filePipes[fid] = relay
	pipesMu.Unlock()

	msg.Type = "file"
	msg.FileID = fid
	if msg.TargetID != "" && msg.TargetID != "all" {
		sendToClient(msg.TargetID, msg)
		sendToClient(msg.FromID, msg)
	} else {
		broadcast(msg)
	}
	json.NewEncoder(w).Encode(map[string]string{"fileId": fid})
}

func handleFilePush(w http.ResponseWriter, r *http.Request) {
	fid := r.URL.Query().Get("id")
	pipesMu.Lock()
	relay, ok := filePipes[fid]
	pipesMu.Unlock()
	if !ok {
		http.Error(w, "傳輸任務不存在", 404)
		return
	}
	<-relay.Ready // 等待接收方點擊下載後才開始零落盤串流傳輸
	defer relay.Writer.Close()
	io.Copy(relay.Writer, r.Body)
	w.Write([]byte("ok"))
}

func handleFilePull(w http.ResponseWriter, r *http.Request) {
	fid := r.URL.Query().Get("id")
	pipesMu.Lock()
	relay, ok := filePipes[fid]
	if ok {
		delete(filePipes, fid)
	}
	pipesMu.Unlock()
	if !ok {
		http.Error(w, "檔案已被領取或已失效", 404)
		return
	}
	close(relay.Ready) // 喚醒發送端開始推流
	w.Header().Set("Content-Disposition", fmt.Sprintf(`attachment; filename="%s"`, relay.FileName))
	w.Header().Set("Content-Type", "application/octet-stream")
	if relay.FileSize > 0 {
		w.Header().Set("Content-Length", fmt.Sprintf("%d", relay.FileSize))
	}
	io.Copy(w, relay.Reader)
	relay.Reader.Close()
}

// 零依賴原生 WebSocket 握手與通訊
func handleWS(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get("Upgrade") != "websocket" {
		http.Error(w, "Need websocket", 400)
		return
	}
	hj, ok := w.(http.Hijacker)
	if !ok {
		return
	}
	conn, buf, err := hj.Hijack()
	if err != nil {
		return
	}
	key := r.Header.Get("Sec-WebSocket-Key")
	h := sha1.New()
	h.Write([]byte(key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"))
	accept := base64.StdEncoding.EncodeToString(h.Sum(nil))

	resp := "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: " + accept + "\r\n\r\n"
	buf.WriteString(resp)
	buf.Flush()

	uid := randID()[:6]
	dev := "Win10"
	if strings.Contains(strings.ToLower(r.UserAgent()), "android") {
		dev = "Android"
	}
	client := &Client{
		ID:     uid,
		Name:   dev + "-" + uid[:4],
		Device: dev,
		Conn:   conn,
		Writer: buf.Writer,
	}

	clientsMu.Lock()
	clients[uid] = client
	clientsMu.Unlock()

	sendToClient(uid, Message{Type: "welcome", FromID: uid, FromName: client.Name})
	broadcastUsers()

	defer func() {
		clientsMu.Lock()
		delete(clients, uid)
		clientsMu.Unlock()
		conn.Close()
		broadcastUsers()
	}()

	for {
		payload, err := readWSFrame(buf.Reader)
		if err != nil {
			break
		}
		var msg Message
		if json.Unmarshal(payload, &msg) == nil {
			msg.FromID = client.ID
			msg.Device = client.Device
			if msg.Type == "rename" && msg.Content != "" {
				client.Name = msg.Content
				broadcastUsers()
			} else {
				msg.FromName = client.Name
				if msg.TargetID != "" && msg.TargetID != "all" {
					sendToClient(msg.TargetID, msg)
					sendToClient(client.ID, msg)
				} else {
					broadcast(msg)
				}
			}
		}
	}
}

func readWSFrame(r *bufio.Reader) ([]byte, error) {
	b1, err := r.ReadByte()
	if err != nil {
		return nil, err
	}
	if b1&0x0f == 8 {
		return nil, io.EOF
	}
	b2, err := r.ReadByte()
	if err != nil {
		return nil, err
	}
	masked := (b2 & 0x80) != 0
	length := uint64(b2 & 0x7f)
	if length == 126 {
		var l uint16
		binary.Read(r, binary.BigEndian, &l)
		length = uint64(l)
	} else if length == 127 {
		binary.Read(r, binary.BigEndian, &length)
	}
	var mask [4]byte
	if masked {
		io.ReadFull(r, mask[:])
	}
	data := make([]byte, length)
	if _, err := io.ReadFull(r, data); err != nil {
		return nil, err
	}
	if masked {
		for i := uint64(0); i < length; i++ {
			data[i] ^= mask[i%4]
		}
	}
	return data, nil
}

func writeWSFrame(c *Client, data []byte) {
	c.Mu.Lock()
	defer c.Mu.Unlock()
	l := len(data)
	c.Writer.WriteByte(0x81)
	if l < 126 {
		c.Writer.WriteByte(byte(l))
	} else if l < 65536 {
		c.Writer.WriteByte(126)
		binary.Write(c.Writer, binary.BigEndian, uint16(l))
	} else {
		c.Writer.WriteByte(127)
		binary.Write(c.Writer, binary.BigEndian, uint64(l))
	}
	c.Writer.Write(data)
	c.Writer.Flush()
}

func broadcast(msg Message) {
	b, _ := json.Marshal(msg)
	clientsMu.RLock()
	defer clientsMu.RUnlock()
	for _, c := range clients {
		writeWSFrame(c, b)
	}
}

func sendToClient(uid string, msg Message) {
	b, _ := json.Marshal(msg)
	clientsMu.RLock()
	c, ok := clients[uid]
	clientsMu.RUnlock()
	if ok {
		writeWSFrame(c, b)
	}
}

func broadcastUsers() {
	clientsMu.RLock()
	list := make([]UserVO, 0, len(clients))
	for _, c := range clients {
		list = append(list, UserVO{ID: c.ID, Name: c.Name, Device: c.Device})
	}
	clientsMu.RUnlock()
	broadcast(Message{Type: "users", Users: list})
}

func getLocalIP() string {
	addrs, _ := net.InterfaceAddrs()
	for _, a := range addrs {
		if ipnet, ok := a.(*net.IPNet); ok && !ipnet.IP.IsLoopback() && ipnet.IP.To4() != nil {
			ip := ipnet.IP.String()
			if strings.HasPrefix(ip, "192.168.") || strings.HasPrefix(ip, "10.") || strings.HasPrefix(ip, "172.") {
				return ip
			}
		}
	}
	return "127.0.0.1"
}

func randID() string {
	b := make([]byte, 8)
	rand.Read(b)
	return hex.EncodeToString(b)
}
