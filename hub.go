package main

import (
	"bufio"
	"crypto/sha1"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

const (
	maxFrameBytes   = 256 << 10
	maxMessageBytes = 1 << 20
	wsReadDeadline  = 90 * time.Second
	wsPingPeriod    = 30 * time.Second
)

var (
	errFrameTooLarge = errors.New("frame too large")
	errNeedMask      = errors.New("client frame not masked")
	errBadFrame      = errors.New("bad frame")
)

/* ---------- 协议消息 ---------- */

type Msg struct {
	T        string   `json:"t"`
	ID       string   `json:"id,omitempty"`
	CID      string   `json:"cid,omitempty"`
	Seq      int64    `json:"seq,omitempty"`
	TS       int64    `json:"ts,omitempty"`
	From     string   `json:"from,omitempty"`
	FromName string   `json:"fromName,omitempty"`
	Device   string   `json:"device,omitempty"`
	To       string   `json:"to,omitempty"`
	Body     string   `json:"body,omitempty"`
	TextID   string   `json:"textId,omitempty"`
	Preview  string   `json:"preview,omitempty"`
	Size     int64    `json:"size,omitempty"`
	FileID   string   `json:"fileId,omitempty"`
	FileName string   `json:"fileName,omitempty"`
	FileSize int64    `json:"fileSize,omitempty"`
	CRC32    uint32   `json:"crc32,omitempty"`
	Token    string   `json:"token,omitempty"`
	Ticket   string   `json:"ticket,omitempty"`
	State    string   `json:"state,omitempty"`
	Reason   string   `json:"reason,omitempty"`
	Peer     string   `json:"peer,omitempty"`
	Users    []UserVO `json:"users,omitempty"`
}

type UserVO struct {
	ID     string `json:"id"`
	Name   string `json:"name"`
	Device string `json:"device"`
}

/* ---------- 客户端 ---------- */

type User struct {
	ID     string
	Name   string
	Device string
	Token  string

	ws   *wsConn
	send chan []byte
	done chan struct{}

	once  sync.Once
	limit *limiter
}

var (
	usersMu sync.RWMutex
	users   = map[string]*User{}

	seqMu  sync.Mutex
	seqNum int64
)

func nextSeq() int64 {
	seqMu.Lock()
	defer seqMu.Unlock()
	seqNum++
	return seqNum
}

func getUser(id string) *User {
	usersMu.RLock()
	defer usersMu.RUnlock()
	return users[id]
}

func snapshotUsers() []*User {
	usersMu.RLock()
	defer usersMu.RUnlock()
	list := make([]*User, 0, len(users))
	for _, u := range users {
		list = append(list, u)
	}
	return list
}

func send(u *User, m Msg) bool {
	if u == nil {
		return false
	}
	b, err := json.Marshal(m)
	if err != nil {
		return false
	}
	select {
	case u.send <- b:
		return true
	default:
		u.kick()
		return false
	}
}

func broadcast(m Msg) {
	b, err := json.Marshal(m)
	if err != nil {
		return
	}
	for _, u := range snapshotUsers() {
		select {
		case u.send <- b:
		default:
			u.kick()
		}
	}
}

func broadcastUsers() {
	list := make([]UserVO, 0, len(users))
	for _, u := range snapshotUsers() {
		list = append(list, UserVO{ID: u.ID, Name: u.Name, Device: u.Device})
	}
	sort.Slice(list, func(i, j int) bool {
		if list[i].Device != list[j].Device {
			return list[i].Device < list[j].Device
		}
		return list[i].Name < list[j].Name
	})
	broadcast(Msg{T: "users", Users: list})
}

func (u *User) kick() {
	u.once.Do(func() {
		close(u.done)
		if u.ws != nil && u.ws.conn != nil {
			u.ws.conn.Close()
		}
		usersMu.Lock()
		delete(users, u.ID)
		usersMu.Unlock()
		broadcastUsers()
	})
}

func (u *User) writeLoop() {
	for {
		select {
		case b := <-u.send:
			if err := u.ws.writeFrame(0x1, b); err != nil {
				u.kick()
				return
			}
		case <-u.done:
			return
		}
	}
}

func (u *User) pingLoop() {
	t := time.NewTicker(wsPingPeriod)
	defer t.Stop()
	for {
		select {
		case <-t.C:
			if err := u.ws.writeFrame(0x9, []byte("p")); err != nil {
				u.kick()
				return
			}
		case <-u.done:
			return
		}
	}
}

/* ---------- 限速 ---------- */

type limiter struct {
	mu     sync.Mutex
	window time.Time
	count  int
}

func (l *limiter) allow() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := time.Now()
	if now.Sub(l.window) > 10*time.Second {
		l.window = now
		l.count = 0
	}
	l.count++
	return l.count <= 80
}

/* ---------- WebSocket 连接 ---------- */

type wsConn struct {
	conn net.Conn
	br   *bufio.Reader
	bw   *bufio.Writer
	wmu  sync.Mutex
}

func (c *wsConn) writeFrame(op byte, p []byte) error {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	if err := c.bw.WriteByte(0x80 | op); err != nil {
		return err
	}
	n := len(p)
	switch {
	case n < 126:
		if err := c.bw.WriteByte(byte(n)); err != nil {
			return err
		}
	case n <= 65535:
		if err := c.bw.WriteByte(126); err != nil {
			return err
		}
		if err := binary.Write(c.bw, binary.BigEndian, uint16(n)); err != nil {
			return err
		}
	default:
		if err := c.bw.WriteByte(127); err != nil {
			return err
		}
		if err := binary.Write(c.bw, binary.BigEndian, uint64(n)); err != nil {
			return err
		}
	}
	if n > 0 {
		if _, err := c.bw.Write(p); err != nil {
			return err
		}
	}
	return c.bw.Flush()
}

func (c *wsConn) readFrame() (bool, byte, []byte, error) {
	h, err := c.br.ReadByte()
	if err != nil {
		return false, 0, nil, err
	}
	fin := h&0x80 != 0
	op := h & 0x0f
	b2, err := c.br.ReadByte()
	if err != nil {
		return false, 0, nil, err
	}
	if b2&0x80 == 0 {
		return false, 0, nil, errNeedMask
	}
	ln := uint64(b2 & 0x7f)
	switch ln {
	case 126:
		var v uint16
		if err := binary.Read(c.br, binary.BigEndian, &v); err != nil {
			return false, 0, nil, err
		}
		ln = uint64(v)
	case 127:
		var v uint64
		if err := binary.Read(c.br, binary.BigEndian, &v); err != nil {
			return false, 0, nil, err
		}
		ln = v
	}
	if ln > maxFrameBytes {
		return false, 0, nil, errFrameTooLarge
	}
	var mask [4]byte
	if _, err := io.ReadFull(c.br, mask[:]); err != nil {
		return false, 0, nil, err
	}
	p := make([]byte, ln)
	if ln > 0 {
		if _, err := io.ReadFull(c.br, p); err != nil {
			return false, 0, nil, err
		}
	}
	for i := range p {
		p[i] ^= mask[i&3]
	}
	return fin, op, p, nil
}

func (c *wsConn) readMessage() ([]byte, error) {
	var assembled []byte
	var firstOp byte
	for {
		fin, op, p, err := c.readFrame()
		if err != nil {
			return nil, err
		}
		switch op {
		case 0x8:
			return nil, io.EOF
		case 0x9:
			c.writeFrame(0xA, p)
			continue
		case 0xA:
			continue
		case 0x1, 0x2:
			firstOp = op
			assembled = append(assembled, p...)
		case 0x0:
			if firstOp == 0 {
				return nil, errBadFrame
			}
			assembled = append(assembled, p...)
		default:
			return nil, errBadFrame
		}
		if len(assembled) > maxMessageBytes {
			return nil, errFrameTooLarge
		}
		if fin && firstOp != 0 {
			return assembled, nil
		}
	}
}

/* ---------- 握手 ---------- */

func handleWS(w http.ResponseWriter, r *http.Request) {
	if !strings.EqualFold(r.Header.Get("Upgrade"), "websocket") ||
		!strings.Contains(strings.ToLower(r.Header.Get("Connection")), "upgrade") {
		http.Error(w, "need websocket", http.StatusBadRequest)
		return
	}
	if o := r.Header.Get("Origin"); o != "" {
		pu, err := url.Parse(o)
		if err != nil || !strings.EqualFold(pu.Host, r.Host) {
			http.Error(w, "bad origin", http.StatusForbidden)
			return
		}
	}
	key := r.Header.Get("Sec-WebSocket-Key")
	if key == "" {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	hj, ok := w.(http.Hijacker)
	if !ok {
		http.Error(w, "hijack unsupported", http.StatusInternalServerError)
		return
	}
	conn, rw, err := hj.Hijack()
	if err != nil {
		return
	}
	h := sha1.New()
	h.Write([]byte(key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"))
	accept := base64.StdEncoding.EncodeToString(h.Sum(nil))
	resp := "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: " + accept + "\r\n\r\n"
	if _, err := rw.WriteString(resp); err != nil {
		conn.Close()
		return
	}
	if err := rw.Flush(); err != nil {
		conn.Close()
		return
	}

	uid := newID()[:6]
	dev := detectDevice(r.UserAgent())
	tok := newID() + newID() + newID() + newID()
	u := &User{
		ID:     uid,
		Name:   dev + "-" + uid[:4],
		Device: dev,
		Token:  tok,
		ws:     &wsConn{conn: conn, br: rw.Reader, bw: rw.Writer},
		send:   make(chan []byte, 64),
		done:   make(chan struct{}),
		limit:  &limiter{},
	}

	usersMu.Lock()
	users[u.ID] = u
	usersMu.Unlock()

	send(u, Msg{T: "welcome", From: u.ID, FromName: u.Name, Device: u.Device, Token: u.Token})
	broadcastUsers()

	go u.writeLoop()
	go u.pingLoop()

	u.readLoop()
	u.kick()
}

func (u *User) readLoop() {
	for {
		u.ws.conn.SetReadDeadline(time.Now().Add(wsReadDeadline))
		data, err := u.ws.readMessage()
		if err != nil {
			return
		}
		if len(data) == 0 {
			continue
		}
		var m Msg
		if err := json.Unmarshal(data, &m); err != nil {
			continue
		}
		u.dispatch(m)
	}
}

func (u *User) dispatch(m Msg) {
	switch m.T {
	case "chat":
		u.handleChat(m)
	case "longtext":
		u.handleLongText(m)
	case "rename":
		u.handleRename(m)
	case "filegone":
		notifyFileGone(u, m.FileID)
	case "ping":
		send(u, Msg{T: "pong", TS: nowTS()})
	}
}

func (u *User) handleRename(m Msg) {
	name := cleanName(m.Body)
	if name == "" {
		return
	}
	u.Name = name
	broadcastUsers()
	send(u, Msg{T: "renamed", FromName: name})
}

func (u *User) handleChat(m Msg) {
	if !u.limit.allow() {
		send(u, Msg{T: "receipt", CID: m.CID, State: "error", Reason: "发送过于频繁，请稍后再试"})
		return
	}
	body := strings.TrimSpace(m.Body)
	if body == "" {
		return
	}
	if len([]byte(body)) > 4096 {
		send(u, Msg{T: "receipt", CID: m.CID, State: "error", Reason: "消息过长，请改用文件发送"})
		return
	}
	to := m.To
	if to == "" {
		to = "all"
	}
	out := Msg{
		T: "chat", ID: newID(), CID: m.CID, Seq: nextSeq(), TS: nowTS(),
		From: u.ID, FromName: u.Name, Device: u.Device, To: to, Body: body,
	}
	if to == "all" {
		broadcast(out)
		return
	}
	target := getUser(to)
	if target == nil {
		send(u, Msg{T: "receipt", CID: m.CID, State: "offline"})
		return
	}
	if !send(target, out) {
		send(u, Msg{T: "receipt", CID: m.CID, State: "offline"})
		return
	}
	send(u, Msg{T: "receipt", CID: m.CID, State: "sent"})
}

func (u *User) handleLongText(m Msg) {
	if !u.limit.allow() {
		send(u, Msg{T: "receipt", CID: m.CID, State: "error", Reason: "发送过于频繁，请稍后再试"})
		return
	}
	to := m.To
	if to == "" {
		to = "all"
	}
	rec, ok := bindText(m.TextID, u.ID, to)
	if !ok {
		send(u, Msg{T: "receipt", CID: m.CID, State: "error", Reason: "长文本已失效，请重新发送"})
		return
	}
	out := Msg{
		T: "longtext", ID: newID(), CID: m.CID, Seq: nextSeq(), TS: nowTS(),
		From: u.ID, FromName: u.Name, Device: u.Device, To: to,
		TextID: rec.ID, Preview: m.Preview, Size: int64(len(rec.Body)),
	}
	if to == "all" {
		broadcast(out)
		return
	}
	target := getUser(to)
	if target == nil {
		send(u, Msg{T: "receipt", CID: m.CID, State: "offline"})
		return
	}
	if !send(target, out) {
		send(u, Msg{T: "receipt", CID: m.CID, State: "offline"})
		return
	}
	send(u, Msg{T: "receipt", CID: m.CID, State: "sent"})
}

/* ---------- 杂项 ---------- */

func cleanName(s string) string {
	s = strings.TrimSpace(s)
	s = strings.Map(func(r rune) rune {
		if r < 0x20 || r == 0x7f {
			return -1
		}
		return r
	}, s)
	if utf8.RuneCountInString(s) > 16 {
		rs := []rune(s)
		s = string(rs[:16])
	}
	return s
}

func detectDevice(ua string) string {
	l := strings.ToLower(ua)
	switch {
	case strings.Contains(l, "android"):
		return "Android"
	case strings.Contains(l, "iphone"), strings.Contains(l, "ipad"), strings.Contains(l, "ios"):
		return "iOS"
	case strings.Contains(l, "windows"):
		return "Windows"
	case strings.Contains(l, "mac os"), strings.Contains(l, "macintosh"):
		return "Mac"
	case strings.Contains(l, "linux"):
		return "Linux"
	}
	return "网页"
}
