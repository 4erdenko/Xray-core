package scenarios

import (
	"bytes"
	"crypto/rand"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/xtls/xray-core/app/dispatcher"
	applog "github.com/xtls/xray-core/app/log"
	"github.com/xtls/xray-core/app/proxyman"
	"github.com/xtls/xray-core/app/reverse"
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/log"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/retry"
	"github.com/xtls/xray-core/common/serial"
	"github.com/xtls/xray-core/common/units"
	core "github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/transport/internet/reality"
	"google.golang.org/protobuf/proto"
)

func xor(b []byte) []byte {
	r := make([]byte, len(b))
	for i, v := range b {
		r[i] = v ^ 'c'
	}
	return r
}

func readFrom(conn net.Conn, timeout time.Duration, length int) []byte {
	b := make([]byte, length)
	deadline := time.Now().Add(timeout)
	conn.SetReadDeadline(deadline)
	n, err := io.ReadFull(conn, b[:length])
	if err != nil {
		fmt.Println("Unexpected error from readFrom:", err)
	}
	return b[:n]
}

func readFrom2(conn net.Conn, timeout time.Duration, length int) ([]byte, error) {
	b := make([]byte, length)
	deadline := time.Now().Add(timeout)
	conn.SetReadDeadline(deadline)
	n, err := io.ReadFull(conn, b[:length])
	if err != nil {
		return nil, err
	}
	return b[:n], nil
}

const serverStartTimeout = 30 * time.Second

var serverDone sync.Map

type startupReadyWriter struct {
	out     io.Writer
	marker  []byte
	mu      sync.Mutex
	pending []byte
	ready   chan struct{}
	done    bool
}

func newStartupReadyWriter(out io.Writer, marker []byte) *startupReadyWriter {
	if out == nil {
		out = io.Discard
	}
	return &startupReadyWriter{
		out:    out,
		marker: marker,
		ready:  make(chan struct{}),
	}
}

func (w *startupReadyWriter) Write(p []byte) (int, error) {
	n, err := w.out.Write(p)
	w.mu.Lock()
	if !w.done {
		w.pending = append(w.pending, p[:n]...)
		if bytes.Contains(w.pending, w.marker) {
			w.done = true
			w.pending = nil
			close(w.ready)
		} else if keep := len(w.marker) - 1; len(w.pending) > keep {
			w.pending = append(w.pending[:0], w.pending[len(w.pending)-keep:]...)
		}
	}
	w.mu.Unlock()
	return n, err
}

func inspectStartupConfig(config *core.Config) (expectsStartedLog bool, needsSettle bool) {
	expectsStartedLog = true
	logType := serial.GetMessageType(&applog.Config{})
	reverseType := serial.GetMessageType(&reverse.Config{})
	for _, app := range config.App {
		switch app.Type {
		case logType:
			inst, err := app.GetInstance()
			if err != nil {
				continue
			}
			cfg, ok := inst.(*applog.Config)
			if !ok {
				continue
			}
			if cfg.ErrorLogType != applog.LogType_Console || cfg.ErrorLogLevel < log.Severity_Warning {
				expectsStartedLog = false
			}
		case reverseType:
			needsSettle = true
		}
	}
	if !expectsStartedLog {
		needsSettle = true
	}
	realityType := serial.GetMessageType(&reality.Config{})
	for _, inbound := range config.Inbound {
		if inbound == nil || inbound.ReceiverSettings == nil {
			continue
		}
		inst, err := inbound.ReceiverSettings.GetInstance()
		if err != nil {
			continue
		}
		receiver, ok := inst.(*proxyman.ReceiverConfig)
		if !ok || receiver.StreamSettings == nil {
			continue
		}
		// REALITY servers probe post-handshake target records asynchronously for 5s;
		// settling after startup keeps the first client 5s wait from waking early.
		if receiver.StreamSettings.SecurityType == realityType {
			needsSettle = true
		}
	}
	return expectsStartedLog, needsSettle
}

type startedServer struct {
	cmd         *exec.Cmd
	readyWriter *startupReadyWriter
	doneCh      chan error
	needsSettle bool
}

func startServerConfig(config *core.Config) (*startedServer, error) {
	err := BuildXray()
	if err != nil {
		return nil, err
	}

	expectsStartedLog, needsSettle := inspectStartupConfig(config)
	marker := []byte("Xray " + core.Version() + " started")
	if !expectsStartedLog {
		marker = []byte("A unified platform for anti-censorship.")
	}

	config = withDefaultApps(config)
	configBytes, err := proto.Marshal(config)
	if err != nil {
		return nil, err
	}
	proc := RunXrayProtobuf(configBytes)
	rw := newStartupReadyWriter(proc.Stdout, marker)
	proc.Stdout = rw

	if err := proc.Start(); err != nil {
		return nil, err
	}

	// Reap the process in one place so CloseServer and startup readiness never double-Wait.
	doneCh := make(chan error, 1)
	go func() {
		doneCh <- proc.Wait()
		close(doneCh)
	}()
	serverDone.Store(proc, doneCh)

	return &startedServer{
		cmd:         proc,
		readyWriter: rw,
		doneCh:      doneCh,
		needsSettle: needsSettle,
	}, nil
}

func waitServerReady(s *startedServer, timeout time.Duration) error {
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-s.readyWriter.ready:
		return nil
	case err := <-s.doneCh:
		if err != nil {
			return errors.New("xray server exited before becoming ready").Base(err)
		}
		return errors.New("xray server exited before becoming ready")
	case <-timer.C:
		return errors.New("timed out waiting for xray server to become ready")
	}
}

func waitServerExit(server *exec.Cmd) {
	if ch, ok := serverDone.LoadAndDelete(server); ok {
		<-ch.(chan error)
		return
	}
	if server.Process != nil {
		server.Process.Wait()
	}
}

func InitializeServerConfigs(configs ...*core.Config) ([]*exec.Cmd, error) {
	servers := make([]*exec.Cmd, 0, len(configs))
	started := make([]*startedServer, 0, len(configs))
	needsSettle := false

	for _, config := range configs {
		s, err := startServerConfig(config)
		if err != nil {
			CloseAllServers(servers)
			return nil, err
		}
		servers = append(servers, s.cmd)
		started = append(started, s)
		if s.needsSettle {
			needsSettle = true
		}
	}

	for _, s := range started {
		if err := waitServerReady(s, serverStartTimeout); err != nil {
			CloseAllServers(servers)
			return nil, err
		}
	}

	if needsSettle {
		time.Sleep(time.Second * 2)
	}

	return servers, nil
}

func InitializeServerConfig(config *core.Config) (*exec.Cmd, error) {
	s, err := startServerConfig(config)
	if err != nil {
		return nil, err
	}
	if err := waitServerReady(s, serverStartTimeout); err != nil {
		CloseServer(s.cmd)
		return nil, err
	}
	if s.needsSettle {
		time.Sleep(time.Second * 2)
	}

	return s.cmd, nil
}

var (
	testBinaryPath    string
	testBinaryCleanFn func()
	testBinaryPathGen sync.Once
)

func genTestBinaryPath() {
	testBinaryPathGen.Do(func() {
		var tempDir string
		common.Must(retry.Timed(5, 100).On(func() error {
			dir, err := os.MkdirTemp("", "xray")
			if err != nil {
				return err
			}
			tempDir = dir
			testBinaryCleanFn = func() { os.RemoveAll(dir) }
			return nil
		}))
		file := filepath.Join(tempDir, "xray.test")
		if runtime.GOOS == "windows" {
			file += ".exe"
		}
		testBinaryPath = file
		fmt.Printf("Generated binary path: %s\n", file)
	})
}

func GetSourcePath() string {
	return filepath.Join("github.com", "xtls", "xray-core", "main")
}

func CloseAllServers(servers []*exec.Cmd) {
	log.Record(&log.GeneralMessage{
		Severity: log.Severity_Info,
		Content:  "Closing all servers.",
	})
	for _, server := range servers {
		if server == nil || server.Process == nil {
			continue
		}
		if runtime.GOOS == "windows" {
			server.Process.Kill()
		} else {
			server.Process.Signal(syscall.SIGTERM)
		}
	}
	for _, server := range servers {
		if server == nil {
			continue
		}
		waitServerExit(server)
	}
	log.Record(&log.GeneralMessage{
		Severity: log.Severity_Info,
		Content:  "All server closed.",
	})
}

func CloseServer(server *exec.Cmd) {
	if server == nil {
		return
	}
	log.Record(&log.GeneralMessage{
		Severity: log.Severity_Info,
		Content:  "Closing server.",
	})
	if server.Process != nil {
		if runtime.GOOS == "windows" {
			server.Process.Kill()
		} else {
			server.Process.Signal(syscall.SIGTERM)
		}
	}
	waitServerExit(server)
	log.Record(&log.GeneralMessage{
		Severity: log.Severity_Info,
		Content:  "Server closed.",
	})
}

func withDefaultApps(config *core.Config) *core.Config {
	config.App = append(config.App, serial.ToTypedMessage(&dispatcher.Config{}))
	config.App = append(config.App, serial.ToTypedMessage(&proxyman.InboundConfig{}))
	config.App = append(config.App, serial.ToTypedMessage(&proxyman.OutboundConfig{}))
	return config
}

func testTCPConn(port net.Port, payloadSize int, timeout time.Duration) func() error {
	return func() error {
		conn, err := net.DialTCP("tcp", nil, &net.TCPAddr{
			IP:   []byte{127, 0, 0, 1},
			Port: int(port),
		})
		if err != nil {
			return err
		}
		defer conn.Close()

		return testTCPConn2(conn, payloadSize, timeout)()
	}
}

func testUDPConn(port net.Port, payloadSize int, timeout time.Duration) func() error {
	return func() error {
		conn, err := net.DialUDP("udp", nil, &net.UDPAddr{
			IP:   []byte{127, 0, 0, 1},
			Port: int(port),
		})
		if err != nil {
			return err
		}
		defer conn.Close()

		return testTCPConn2(conn, payloadSize, timeout)()
	}
}

func testTCPConn2(conn net.Conn, payloadSize int, timeout time.Duration) func() error {
	return func() (err1 error) {
		start := time.Now()
		defer func() {
			var m runtime.MemStats
			runtime.ReadMemStats(&m)
			// For info on each, see: https://golang.org/pkg/runtime/#MemStats
			fmt.Println("testConn finishes:", time.Since(start).Milliseconds(), "ms\t",
				err1, "\tAlloc =", units.ByteSize(m.Alloc).String(),
				"\tTotalAlloc =", units.ByteSize(m.TotalAlloc).String(),
				"\tSys =", units.ByteSize(m.Sys).String(),
				"\tNumGC =", m.NumGC)
		}()
		singleWrite := func(length int) error {
			payload := make([]byte, length)
			common.Must2(rand.Read(payload))

			nBytes, err := conn.Write(payload)
			if err != nil {
				return err
			}
			if nBytes != len(payload) {
				return errors.New("expect ", len(payload), " written, but actually ", nBytes)
			}

			response, err := readFrom2(conn, timeout, length)
			if err != nil {
				return err
			}
			_ = response

			if r := bytes.Compare(response, xor(payload)); r != 0 {
				return errors.New(r)
			}

			return nil
		}
		for payloadSize > 0 {
			sizeToWrite := 1024
			if payloadSize < 1024 {
				sizeToWrite = payloadSize
			}
			if err := singleWrite(sizeToWrite); err != nil {
				return err
			}
			payloadSize -= sizeToWrite
		}
		return nil
	}
}

func WaitConnAvailableWithTest(t *testing.T, testFunc func() error) bool {
	for i := 1; ; i++ {
		if i > 10 {
			t.Log("All attempts failed to test tcp conn")
			return false
		}
		time.Sleep(time.Millisecond * 10)
		if err := testFunc(); err != nil {
			t.Log("err ", err)
		} else {
			t.Log("success with", i, "attempts")
			break
		}
	}
	return true
}
