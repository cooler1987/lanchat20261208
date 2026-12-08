package main

import (
	"bufio"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"embed"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"flag"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"
)

//go:embed index.html app.js
var assets embed.FS

const (
	cookieName    = "lc_room"
	cookieMaxAge  = 7 * 24 * 3600
	maxTextBytes  = 12 << 20 // 单条长文本上限 12MB
	maxOfferBytes = int64(8) << 30
)

var (
	serverPort string
	roomCode   string
	appSecret  []byte
	useTLS     bool
	logOn      bool
	autoOpen   bool
	localIPs   []string
	primaryIP  string

	logMu sync.Mutex
	logF  *os.File
)

type ctxKey int

const ctxUser ctxKey = 1

func main() {
	port := flag.String("port", "8080", "监听端口")
	code := flag.String("code", "", "房间访问码；留空则启动时交互输入，直接回车表示无密码")
	flag.BoolVar(&useTLS, "tls", false, "使用自签名 HTTPS（手机首次访问需手动信任证书）")
	flag.BoolVar(&logOn, "log", false, "开启错误日志，写入程序同目录 lanchat.log（默认关闭）")
	flag.BoolVar(&autoOpen, "open", false, "启动后自动用默认浏览器打开大厅")
	flag.Parse()

	serverPort = *port
	initLogger()
	defer closeLogger()

	appSecret = make([]byte, 32)
	rand.Read(appSecret)

	roomCode = strings.TrimSpace(*code)
	if roomCode == "" {
		fmt.Print("请设置房间访问码（直接回车表示无密码）：")
		line, _ := bufio.NewReader(os.Stdin).ReadString('\n')
		roomCode = strings.TrimSpace(line)
	}

	detectLANIPs()

	mux := http.NewServeMux()
	mux.HandleFunc("/", roomAuth(handleIndex))
	mux.HandleFunc("/app.js", roomAuth(handleAppJS))
	mux.HandleFunc("/favicon.ico", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusNoContent) })
	mux.HandleFunc("/info", roomAuth(sessAuth(handleInfo)))
	mux.HandleFunc("/text", roomAuth(sessAuth(handleText)))
	mux.HandleFunc("/file/offer", roomAuth(sessAuth(handleOffer)))
	mux.HandleFunc("/file/pull", roomAuth(handlePull))
	mux.HandleFunc("/file/upload", roomAuth(sessAuth(handleUpload)))
	mux.HandleFunc("/ws", roomAuth(handleWS))

	startJanitor()

	handler := recoverWrap(securityHeaders(mux))

	ln, err := net.Listen("tcp", "0.0.0.0:"+serverPort)
	if err != nil {
		logErr("listen: %v", err)
		fmt.Println("启动失败：", err)
		return
	}

	srv := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 15 * time.Second,
		IdleTimeout:       180 * time.Second,
	}
	if useTLS {
		cfg, cerr := selfSignedTLS()
		if cerr != nil {
			logErr("tls: %v", cerr)
			fmt.Println("生成证书失败：", cerr)
			return
		}
		srv.TLSConfig = cfg
	}

	fmt.Println()
	fmt.Println("=== 局域网快传 ===")
	fmt.Println("大厅地址：", joinURL(mainIPAddr()))
	for _, ip := range localIPs {
		if ip != mainIPAddr() {
			fmt.Println("备用地址：", joinURL(ip))
		}
	}
	fmt.Println("用手机扫码或浏览器打开上面的地址即可进房。")
	fmt.Println()

	if autoOpen {
		openURL(joinURL(primaryIP))
	}

	if useTLS {
		err = srv.ServeTLS(ln, "", "")
	} else {
		err = srv.Serve(ln)
	}
	if err != nil && err != http.ErrServerClosed {
		logErr("serve: %v", err)
	}
}

/* ---------- 基础工具 ---------- */

func newID() string {
	b := make([]byte, 8)
	rand.Read(b)
	return hex.EncodeToString(b)
}

func nowTS() int64 { return time.Now().UnixMilli() }

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	if err := json.NewEncoder(w).Encode(v); err != nil {
		logErr("json write: %v", err)
	}
}

func mainIPAddr() string {
	if primaryIP != "" {
		return primaryIP
	}
	if len(localIPs) > 0 {
		return localIPs[0]
	}
	return "127.0.0.1"
}

func joinURL(ip string) string {
	scheme := "http"
	if useTLS {
		scheme = "https"
	}
	base := fmt.Sprintf("%s://%s/", scheme, net.JoinHostPort(ip, serverPort))
	if roomCode != "" {
		base += "?code=" + url.QueryEscape(roomCode)
	}
	return base
}

func detectLANIPs() {
	seen := map[string]bool{}
	add := func(ip string) {
		if ip == "" || seen[ip] {
			return
		}
		seen[ip] = true
		localIPs = append(localIPs, ip)
	}

	// 默认路由出口地址优先（不会真的发包）
	if conn, err := net.Dial("udp4", "8.8.8.8:80"); err == nil {
		if a, ok := conn.LocalAddr().(*net.UDPAddr); ok && a.IP.To4() != nil {
			if ip := a.IP.String(); !strings.HasPrefix(ip, "169.254.") && !strings.HasPrefix(ip, "127.") {
				primaryIP = ip
			}
		}
		conn.Close()
	}

	var others []string
	ifaces, _ := net.Interfaces()
	for _, it := range ifaces {
		if it.Flags&net.FlagUp == 0 || it.Flags&net.FlagLoopback != 0 {
			continue
		}
		if isVirtualIface(it.Name) {
			continue
		}
		addrs, _ := it.Addrs()
		for _, a := range addrs {
			ipn, ok := a.(*net.IPNet)
			if !ok || ipn.IP.To4() == nil {
				continue
			}
			ip := ipn.IP.To4().String()
			if ip == primaryIP || strings.HasPrefix(ip, "169.254.") || strings.HasPrefix(ip, "127.") {
				continue
			}
			others = append(others, ip)
		}
	}

	if primaryIP != "" {
		add(primaryIP)
	}
	for _, ip := range others {
		add(ip)
	}
	if len(localIPs) == 0 {
		add("127.0.0.1")
	}
}

func isVirtualIface(name string) bool {
	n := strings.ToLower(name)
	for _, k := range []string{"vmware", "vbox", "virtual", "vethernet", "hyper", "wsl", "tailscale", "zerotier", "docker", "br-", "veth", "utun", "tap", "tun", "bluetooth", "npcap", "loopback"} {
		if strings.Contains(n, k) {
			return true
		}
	}
	return false
}

/* ---------- 日志 ---------- */

func initLogger() {
	if !logOn {
		return
	}
	exe, err := os.Executable()
	if err != nil {
		return
	}
	f, err := os.OpenFile(filepath.Join(filepath.Dir(exe), "lanchat.log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return
	}
	logF = f
	logMu.Lock()
	fmt.Fprintf(logF, "\n=== %s 启动 ===\n", time.Now().Format("2006-01-02 15:04:05"))
	logMu.Unlock()
}

func closeLogger() {
	if logF != nil {
		logF.Close()
	}
}

func logErr(format string, a ...any) {
	logMu.Lock()
	defer logMu.Unlock()
	if logF == nil {
		return
	}
	fmt.Fprintf(logF, "[%s] ERROR %s\n", time.Now().Format("2006-01-02 15:04:05"), fmt.Sprintf(format, a...))
}

func openURL(u string) {
	var cmd *exec.Cmd
	switch runtime.GOOS {
	case "windows":
		cmd = exec.Command("rundll32", "url.dll,FileProtocolHandler", u)
	case "darwin":
		cmd = exec.Command("open", u)
	default:
		cmd = exec.Command("xdg-open", u)
	}
	if err := cmd.Start(); err != nil {
		logErr("open browser: %v", err)
	}
}

/* ---------- 中间件 ---------- */

func hostAllowed(hostport string) bool {
	host := hostport
	if h, _, err := net.SplitHostPort(hostport); err == nil {
		host = h
	}
	host = strings.Trim(host, "[]")
	if host == "" || host == "localhost" || host == "127.0.0.1" || host == "::1" {
		return true
	}
	if hn, err := os.Hostname(); err == nil && strings.EqualFold(host, hn) {
		return true
	}
	if strings.HasSuffix(strings.ToLower(host), ".local") {
		return true
	}
	for _, ip := range localIPs {
		if host == ip {
			return true
		}
	}
	return false
}

func securityHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !hostAllowed(r.Host) {
			http.Error(w, "非法 Host，请用本机 IP 访问", http.StatusForbidden)
			return
		}
		h := w.Header()
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("X-Frame-Options", "DENY")
		h.Set("Referrer-Policy", "no-referrer")
		h.Set("Content-Security-Policy",
			"default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data: blob:; connect-src 'self' ws: wss:; base-uri 'none'; form-action 'self'; frame-ancestors 'none'")
		next.ServeHTTP(w, r)
	})
}

func recoverWrap(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if rec := recover(); rec != nil {
				logErr("panic %s %s: %v", r.Method, r.URL.Path, rec)
			}
		}()
		next.ServeHTTP(w, r)
	})
}

const loginPageHTML = `<!DOCTYPE html><html lang="zh-CN"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>需要访问码</title>
<style>body{font-family:-apple-system,"Microsoft YaHei",sans-serif;background:#eef1f6;display:flex;justify-content:center;align-items:center;height:100vh;margin:0}
.box{background:#fff;padding:28px 26px;border-radius:14px;box-shadow:0 8px 30px rgba(0,0,0,.08);width:280px;text-align:center}
h2{font-size:17px;margin:0 0 6px}p{color:#889;font-size:13px;margin:0 0 18px}
input{width:100%;box-sizing:border-box;padding:10px 12px;border:1px solid #dcdfe6;border-radius:8px;font-size:14px;outline:none}
input:focus{border-color:#2b7de9}button{margin-top:12px;width:100%;padding:10px;border:0;border-radius:8px;background:#2b7de9;color:#fff;font-size:15px;cursor:pointer}</style>
</head><body><form class="box" method="get" action="/">
<h2>🔒 需要房间访问码</h2><p>请向房主索取访问码</p>
<input name="code" autocomplete="off" autocapitalize="off" spellcheck="false" placeholder="输入访问码" autofocus>
<button type="submit">进入大厅</button></form></body></html>`

func roomOK(r *http.Request) bool {
	if roomCode == "" {
		return true
	}
	c, err := r.Cookie(cookieName)
	if err != nil {
		return false
	}
	return hmac.Equal([]byte(c.Value), []byte(roomCookieValue()))
}

func roomCookieValue() string {
	m := hmac.New(sha256.New, appSecret)
	m.Write([]byte("room"))
	return hex.EncodeToString(m.Sum(nil))
}

func roomAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if roomOK(r) {
			next(w, r)
			return
		}
		if code := r.URL.Query().Get("code"); code != "" && code == roomCode {
			http.SetCookie(w, &http.Cookie{
				Name:     cookieName,
				Value:    roomCookieValue(),
				Path:     "/",
				HttpOnly: true,
				SameSite: http.SameSiteLaxMode,
				MaxAge:   cookieMaxAge,
			})
			// 用掉 code 后跳回干净地址，避免留在历史/分享里
			q := r.URL.Query()
			q.Del("code")
			dest := r.URL.Path
			if enc := q.Encode(); enc != "" {
				dest += "?" + enc
			}
			http.Redirect(w, r, dest, http.StatusSeeOther)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.WriteHeader(http.StatusUnauthorized)
		io.WriteString(w, loginPageHTML)
	}
}

func sessAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		u := userFromRequest(r)
		if u == nil {
			w.Header().Set("Content-Type", "text/plain; charset=utf-8")
			w.WriteHeader(http.StatusUnauthorized)
			io.WriteString(w, "会话已失效，请刷新页面")
			return
		}
		next(w, r.WithContext(context.WithValue(r.Context(), ctxUser, u)))
	}
}

func sessionUser(r *http.Request) *User {
	u, _ := r.Context().Value(ctxUser).(*User)
	return u
}

func userFromRequest(r *http.Request) *User {
	tok := r.Header.Get("X-Session")
	if tok == "" {
		return nil
	}
	usersMu.RLock()
	defer usersMu.RUnlock()
	for _, u := range users {
		if u.Token == tok {
			return u
		}
	}
	return nil
}

/* ---------- 静态资源与信息 ---------- */

func handleIndex(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		http.NotFound(w, r)
		return
	}
	serveAsset(w, "index.html", "text/html; charset=utf-8")
}

func handleAppJS(w http.ResponseWriter, r *http.Request) {
	serveAsset(w, "app.js", "application/javascript; charset=utf-8")
}

func serveAsset(w http.ResponseWriter, name, ctype string) {
	data, err := assets.ReadFile(name)
	if err != nil {
		http.NotFound(w, nil)
		return
	}
	w.Header().Set("Content-Type", ctype)
	w.Header().Set("Cache-Control", "no-cache")
	w.Write(data)
}

func handleInfo(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, map[string]any{
		"url":  joinURL(mainIPAddr()),
		"code": roomCode,
		"ips":  localIPs,
	})
}

/* ---------- 自签名证书 ---------- */

func selfSignedTLS() (*tls.Config, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		return nil, err
	}
	tmpl := &x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: "LanChat Local"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().AddDate(5, 0, 0),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		DNSNames:              []string{"localhost"},
	}
	for _, ip := range append(localIPs, "127.0.0.1") {
		if x := net.ParseIP(ip); x != nil {
			tmpl.IPAddresses = append(tmpl.IPAddresses, x)
		}
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		return nil, err
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		return nil, err
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return nil, err
	}
	return &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}, nil
}
