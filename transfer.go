package main

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"html"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"
)

var (
	errStreamTimeout  = errors.New("receiver did not start")
	errStreamCanceled = errors.New("receiver canceled")
	errSenderGone     = errors.New("sender gone")
)

/* ---------- 文件 offer / stream ---------- */

type offerRec struct {
	ID        string
	OwnerID   string
	OwnerName string
	To        string // "all" 或对方 ID
	FileName  string
	Size      int64
	CRC32     uint32
	Created   time.Time
}

type streamRec struct {
	Token      string
	OfferID    string
	SenderID   string
	ReceiverID string
	Size       int64

	pr *io.PipeReader
	pw *io.PipeWriter

	created time.Time
	once    sync.Once
}

var (
	offersMu sync.Mutex
	offers   = map[string]*offerRec{}

	streamsMu sync.Mutex
	streams   = map[string]*streamRec{}
)

func (s *streamRec) complete() {
	s.once.Do(func() {
		s.pw.Close()
		streamsMu.Lock()
		delete(streams, s.Token)
		streamsMu.Unlock()
	})
}

func (s *streamRec) abort(err error) {
	s.once.Do(func() {
		if err == nil {
			err = errStreamCanceled
		}
		s.pr.CloseWithError(err)
		s.pw.CloseWithError(err)
		streamsMu.Lock()
		delete(streams, s.Token)
		streamsMu.Unlock()
	})
}

func mkTicket(offerID, uid string) string {
	m := hmac.New(sha256.New, appSecret)
	m.Write([]byte("ticket|" + offerID + "|" + uid))
	return hex.EncodeToString(m.Sum(nil))
}

func checkTicket(offerID, uid, ticket string) bool {
	if ticket == "" || uid == "" {
		return false
	}
	return hmac.Equal([]byte(ticket), []byte(mkTicket(offerID, uid)))
}

/* ---------- 发文件 ---------- */

type offerReq struct {
	To      string `json:"to"`
	Name    string `json:"name"`
	Size    int64  `json:"size"`
	CRC32   uint32 `json:"crc32"`
	IsImage bool   `json:"isImage"`
}

func handleOffer(w http.ResponseWriter, r *http.Request) {
	u := sessionUser(r)
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, 8<<10)
	var req offerReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, map[string]any{"ok": false, "reason": "请求格式错误"})
		return
	}
	req.Name = safeFileName(req.Name)
	if req.Size <= 0 || req.Size > maxOfferBytes {
		writeJSON(w, map[string]any{"ok": false, "reason": "文件大小超出限制（最大 8GB）"})
		return
	}
	to := req.To
	if to == "" {
		to = "all"
	}
	if to != "all" && getUser(to) == nil {
		writeJSON(w, map[string]any{"ok": false, "reason": "对方已离线，请重新选择接收人"})
		return
	}

	o := &offerRec{
		ID:        newID(),
		OwnerID:   u.ID,
		OwnerName: u.Name,
		To:        to,
		FileName:  req.Name,
		Size:      req.Size,
		CRC32:     req.CRC32,
		Created:   time.Now(),
	}
	offersMu.Lock()
	offers[o.ID] = o
	offersMu.Unlock()
	time.AfterFunc(30*time.Minute, func() {
		offersMu.Lock()
		delete(offers, o.ID)
		offersMu.Unlock()
	})

	base := Msg{
		T: "file", ID: newID(), Seq: nextSeq(), TS: nowTS(),
		From: u.ID, FromName: u.Name, Device: u.Device,
		To: to, FileID: o.ID, FileName: o.FileName, FileSize: o.Size, CRC32: o.CRC32,
	}
	if to == "all" {
		for _, c := range snapshotUsers() {
			m := base
			m.Ticket = mkTicket(o.ID, c.ID)
			send(c, m)
		}
	} else {
		m := base
		m.Ticket = mkTicket(o.ID, to)
		send(getUser(to), m)
		// 发送端自己也留一张卡片，用于显示"等待对方接收"
		m2 := base
		m2.Ticket = mkTicket(o.ID, u.ID)
		send(u, m2)
	}
	writeJSON(w, map[string]any{"ok": true, "fileId": o.ID})
}

/* ---------- 接收文件 ---------- */

func handlePull(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	id := r.URL.Query().Get("id")
	if id == "" {
		writeStatusPage(w, http.StatusBadRequest, "参数缺失", "下载链接不完整，请刷新页面后重试。")
		return
	}
	viewer := ""
	if u := userFromRequest(r); u != nil {
		viewer = u.ID
	} else {
		uid := r.URL.Query().Get("u")
		if checkTicket(id, uid, r.URL.Query().Get("t")) {
			viewer = uid
		}
	}

	offersMu.Lock()
	o, ok := offers[id]
	offersMu.Unlock()
	if !ok {
		writeStatusPage(w, http.StatusGone, "文件已失效", "文件记录已过期，请让对方重新发送。")
		return
	}
	if viewer == "" {
		writeStatusPage(w, http.StatusForbidden, "请刷新页面", "会话信息丢失，请刷新大厅页面后重试。")
		return
	}
	if o.To != "all" && viewer != o.To && viewer != o.OwnerID {
		writeStatusPage(w, http.StatusForbidden, "无权接收", "这个文件是私聊发送的，只能由指定接收人领取。")
		return
	}

	owner := getUser(o.OwnerID)
	if owner == nil {
		writeStatusPage(w, http.StatusGone, "发送端已离线", "对方页面已关闭，请让对方重新打开后再发送。")
		return
	}
	if r.Method == http.MethodHead {
		w.Header().Set("Content-Type", "application/octet-stream")
		w.WriteHeader(http.StatusOK)
		return
	}

	st := &streamRec{
		Token:      newID() + newID(),
		OfferID:    o.ID,
		SenderID:   o.OwnerID,
		ReceiverID: viewer,
		Size:       o.Size,
		created:    time.Now(),
	}
	st.pr, st.pw = io.Pipe()
	streamsMu.Lock()
	streams[st.Token] = st
	streamsMu.Unlock()

	if !send(owner, Msg{T: "pushreq", FileID: o.ID, Token: st.Token}) {
		st.abort(errSenderGone)
		writeStatusPage(w, http.StatusGone, "发送端无响应", "对方可能已离线，请稍后重试。")
		return
	}

	var (
		started   = make(chan struct{})
		done      = make(chan struct{})
		startOnce sync.Once
		aborted   int32
		written   int64
	)
	setHeaders := func() {
		if atomic.LoadInt32(&aborted) == 1 {
			return
		}
		h := w.Header()
		h.Set("Content-Type", "application/octet-stream")
		h.Set("Content-Disposition", contentDisposition(o.FileName))
		h.Set("Content-Length", strconv.FormatInt(o.Size, 10))
		h.Set("Cache-Control", "no-store")
		close(started)
	}

	go func() {
		defer close(done)
		defer startOnce.Do(setHeaders)
		buf := make([]byte, 32<<10)
		for {
			n, err := st.pr.Read(buf)
			if n > 0 {
				if atomic.LoadInt32(&aborted) == 1 {
					return
				}
				startOnce.Do(setHeaders)
				if _, werr := w.Write(buf[:n]); werr != nil {
					atomic.StoreInt32(&aborted, 1)
					st.abort(werr)
					return
				}
				atomic.AddInt64(&written, int64(n))
				if f, ok := w.(http.Flusher); ok {
					f.Flush()
				}
			}
			if err != nil {
				return
			}
		}
	}()

	peer := ""
	if ru := getUser(viewer); ru != nil {
		peer = ru.Name
	}

	select {
	case <-started:
		<-done
		eventFileDone(o, peer, atomic.LoadInt64(&written))
	case <-time.After(20 * time.Second):
		atomic.StoreInt32(&aborted, 1)
		st.abort(errStreamTimeout)
		<-done
		eventFileDone(o, peer, -1)
		writeStatusPage(w, http.StatusBadGateway, "对方没有开始传输", "发送端浏览器没有响应，请让对方确认页面仍在，然后重试。")
	case <-r.Context().Done():
		atomic.StoreInt32(&aborted, 1)
		st.abort(errStreamCanceled)
		<-done
		eventFileDone(o, peer, 0)
	}
}

func eventFileDone(o *offerRec, peer string, bytes int64) {
	owner := getUser(o.OwnerID)
	if owner == nil {
		return
	}
	state := "done"
	reason := ""
	switch {
	case bytes < 0:
		state = "fail"
		reason = "对方未开始接收"
	case bytes == 0:
		state = "cancel"
		reason = "接收方已取消"
	}
	send(owner, Msg{T: "fileevent", FileID: o.ID, State: state, Peer: peer, Size: bytes, Reason: reason})
}

func contentDisposition(name string) string {
	ascii := strings.Map(func(r rune) rune {
		if r < 0x20 || r > 0x7e || r == '"' || r == '\\' {
			return '_'
		}
		return r
	}, name)
	return `attachment; filename="` + ascii + `"; filename*=UTF-8''` + url.PathEscape(name)
}

func safeFileName(s string) string {
	s = strings.TrimSpace(strings.ReplaceAll(s, "\\", "/"))
	if i := strings.LastIndex(s, "/"); i >= 0 {
		s = s[i+1:]
	}
	s = strings.Map(func(r rune) rune {
		if r < 0x20 || r == 0x7f {
			return -1
		}
		return r
	}, s)
	if s == "" || s == "." || s == ".." {
		s = "file"
	}
	if utf8.RuneCountInString(s) > 120 {
		rs := []rune(s)
		s = string(rs[:120])
	}
	return s
}

func writeStatusPage(w http.ResponseWriter, code int, title, detail string) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(code)
	io.WriteString(w, `<!DOCTYPE html><html lang="zh-CN"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>`+html.EscapeString(title)+`</title>
<style>body{font-family:-apple-system,"Microsoft YaHei",sans-serif;background:#eef1f6;display:flex;justify-content:center;align-items:center;height:100vh;margin:0}
.box{background:#fff;padding:26px;border-radius:14px;box-shadow:0 8px 30px rgba(0,0,0,.08);max-width:320px;text-align:center}
h2{font-size:17px;margin:0 0 8px}p{color:#778;font-size:13px;line-height:1.6;margin:0}
button{margin-top:16px;padding:9px 18px;border:0;border-radius:8px;background:#2b7de9;color:#fff;font-size:14px;cursor:pointer}</style>
</head><body><div class="box"><h2>`+html.EscapeString(title)+`</h2><p>`+html.EscapeString(detail)+`</p>
<button onclick="history.back()">返回大厅</button></div></body></html>`)
}

/* ---------- 发送端推流 ---------- */

func handleUpload(w http.ResponseWriter, r *http.Request) {
	u := sessionUser(r)
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	tok := r.URL.Query().Get("token")
	streamsMu.Lock()
	st, ok := streams[tok]
	streamsMu.Unlock()
	if !ok {
		http.Error(w, "传输任务不存在或已过期", http.StatusNotFound)
		return
	}
	if st.SenderID != u.ID {
		http.Error(w, "无权发送该文件", http.StatusForbidden)
		return
	}

	n, err := io.Copy(st.pw, r.Body)
	if err != nil {
		st.abort(err)
		logErr("upload %s: %v", st.OfferID, err)
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	if st.Size > 0 && n != st.Size {
		logErr("upload size mismatch: want %d got %d", st.Size, n)
	}
	st.complete()
	w.WriteHeader(http.StatusOK)
}

func notifyFileGone(u *User, offerID string) {
	streamsMu.Lock()
	var list []*streamRec
	for _, s := range streams {
		if s.OfferID == offerID && s.SenderID == u.ID {
			list = append(list, s)
		}
	}
	streamsMu.Unlock()
	for _, s := range list {
		s.abort(errSenderGone)
	}
}

/* ---------- 长文本 ---------- */

type textRec struct {
	ID      string
	OwnerID string
	To      string
	Body    string
	Created time.Time
}

const maxTextTotal = int64(64) << 20

var (
	textsMu  sync.Mutex
	texts    = map[string]*textRec{}
	textSize int64
)

func handleText(w http.ResponseWriter, r *http.Request) {
	u := sessionUser(r)
	switch r.Method {
	case http.MethodPost:
		r.Body = http.MaxBytesReader(w, r.Body, maxTextBytes)
		body, err := io.ReadAll(r.Body)
		if err != nil {
			writeJSON(w, map[string]any{"ok": false, "reason": "文本超过 12MB 上限，请改用文件发送"})
			return
		}
		if len(body) == 0 {
			writeJSON(w, map[string]any{"ok": false, "reason": "内容为空"})
			return
		}
		rec := &textRec{ID: newID(), OwnerID: u.ID, Body: string(body), Created: time.Now()}
		textsMu.Lock()
		texts[rec.ID] = rec
		textSize += int64(len(rec.Body))
		evictTextsLocked()
		textsMu.Unlock()
		writeJSON(w, map[string]any{"ok": true, "id": rec.ID, "size": len(body)})
	case http.MethodGet:
		id := r.URL.Query().Get("id")
		textsMu.Lock()
		rec, ok := texts[id]
		textsMu.Unlock()
		if !ok {
			writeStatusPage(w, http.StatusGone, "文本已过期", "长文本保存 2 小时后自动清除。")
			return
		}
		if rec.OwnerID != u.ID && rec.To != "all" && rec.To != u.ID {
			writeStatusPage(w, http.StatusForbidden, "无权查看", "这条长文本是私聊发送的。")
			return
		}
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		io.WriteString(w, rec.Body)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func bindText(id, owner, to string) (*textRec, bool) {
	textsMu.Lock()
	defer textsMu.Unlock()
	rec, ok := texts[id]
	if !ok || rec.OwnerID != owner {
		return nil, false
	}
	rec.To = to
	return rec, true
}

func evictTextsLocked() {
	if textSize <= maxTextTotal {
		return
	}
	keys := make([]string, 0, len(texts))
	for k := range texts {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return texts[keys[i]].Created.Before(texts[keys[j]].Created) })
	for _, k := range keys {
		if textSize <= maxTextTotal {
			break
		}
		textSize -= int64(len(texts[k].Body))
		delete(texts, k)
	}
}

/* ---------- 定时清理 ---------- */

func startJanitor() {
	go func() {
		t := time.NewTicker(30 * time.Second)
		defer t.Stop()
		for range t.C {
			now := time.Now()
			offersMu.Lock()
			for k, o := range offers {
				if now.Sub(o.Created) > 30*time.Minute {
					delete(offers, k)
				}
			}
			offersMu.Unlock()

			streamsMu.Lock()
			var stale []*streamRec
			for _, s := range streams {
				if now.Sub(s.created) > 5*time.Minute {
					stale = append(stale, s)
				}
			}
			streamsMu.Unlock()
			for _, s := range stale {
				s.abort(errStreamTimeout)
			}

			textsMu.Lock()
			for k, rec := range texts {
				if now.Sub(rec.Created) > 2*time.Hour {
					textSize -= int64(len(rec.Body))
					delete(texts, k)
				}
			}
			textsMu.Unlock()
		}
	}()
}
