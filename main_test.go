package main

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// fakeChecker — заміна HTTPChecker без мережі: фіксована затримка та передбачувані відповіді.
type fakeChecker struct{ delay time.Duration }

func (f fakeChecker) Check(url string) Result {
	time.Sleep(f.delay)
	switch {
	case strings.Contains(url, "bad"):
		return Result{URL: url, Duration: f.delay, Err: errors.New("fake: no such host")}
	case strings.Contains(url, "404"):
		return Result{URL: url, StatusCode: 404, Status: "404 Not Found", Duration: f.delay}
	default:
		return Result{URL: url, StatusCode: 200, Status: "200 OK", Duration: f.delay}
	}
}

// Перевірка, що обидва типи задовольняють інтерфейс (помилка компіляції, якщо ні).
var (
	_ Checker = (*HTTPChecker)(nil)
	_ Checker = fakeChecker{}
)

func TestHTTPChecker_StatusCodes(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/missing" {
			http.NotFound(w, r)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	c := NewHTTPChecker(2 * time.Second)

	ok := c.Check(srv.URL + "/ok")
	if ok.Err != nil || ok.StatusCode != 200 || ok.Duration <= 0 {
		t.Fatalf("очікувався 200 без помилки, отримано %+v", ok)
	}

	missing := c.Check(srv.URL + "/missing")
	if missing.Err != nil || missing.StatusCode != 404 {
		t.Fatalf("очікувався 404 без помилки, отримано %+v", missing)
	}
}

func TestHTTPChecker_ConnectionError(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	url := srv.URL
	srv.Close() // порт більше не слухає

	res := NewHTTPChecker(time.Second).Check(url)
	if res.Err == nil || res.StatusCode != 0 {
		t.Fatalf("очікувалась мережева помилка, отримано %+v", res)
	}
}

func TestHTTPChecker_Timeout(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(300 * time.Millisecond)
	}))
	defer srv.Close()

	res := NewHTTPChecker(50 * time.Millisecond).Check(srv.URL)
	if res.Err == nil {
		t.Fatal("очікувався таймаут")
	}
}

func TestSummaryAdd(t *testing.T) {
	var s Summary
	s.Add(Result{StatusCode: 200})
	s.Add(Result{StatusCode: 404})
	s.Add(Result{Err: errors.New("x")})

	want := Summary{Total: 3, OK: 1, OtherStatus: 1, Errors: 1}
	if s != want {
		t.Fatalf("отримано %+v, очікувалось %+v", s, want)
	}
	if s.Connected() != 2 {
		t.Fatalf("Connected() = %d, очікувалось 2", s.Connected())
	}
}

func testURLs(n int) []string {
	urls := make([]string, 0, n)
	for i := 0; i < n; i++ {
		switch i % 3 {
		case 0:
			urls = append(urls, fmt.Sprintf("https://ok-%d.test", i))
		case 1:
			urls = append(urls, fmt.Sprintf("https://x-%d.test/404", i))
		default:
			urls = append(urls, fmt.Sprintf("https://bad-%d.test", i))
		}
	}
	return urls
}

// Запускайте з -race: перевіряє відсутність гонитви на лічильниках.
func TestConcurrentMutex_CountsAreCorrect(t *testing.T) {
	urls := testURLs(60) // 20 / 20 / 20
	var seen int
	var seenMu = make(chan struct{}, 1)
	seenMu <- struct{}{}

	s, _ := runConcurrentMutex(fakeChecker{}, urls, func(Result) {
		<-seenMu
		seen++
		seenMu <- struct{}{}
	})

	want := Summary{Total: 60, OK: 20, OtherStatus: 20, Errors: 20}
	if s != want {
		t.Fatalf("отримано %+v, очікувалось %+v", s, want)
	}
	if seen != 60 {
		t.Fatalf("колбек викликано %d разів, очікувалось 60", seen)
	}
}

func TestConcurrentChannel_ReturnsAllResults(t *testing.T) {
	urls := testURLs(30)
	results, _ := runConcurrentChannel(fakeChecker{}, urls)

	if len(results) != len(urls) {
		t.Fatalf("отримано %d результатів, очікувалось %d", len(results), len(urls))
	}
	if got := summarize(results); got.Total != 30 || got.Errors != 10 {
		t.Fatalf("неочікувана статистика: %+v", got)
	}
}

func TestConcurrentIsFasterThanSequential(t *testing.T) {
	urls := testURLs(6)
	c := fakeChecker{delay: 100 * time.Millisecond}

	_, seq := runSequential(c, urls)
	_, conc := runConcurrentChannel(c, urls)

	if seq < 600*time.Millisecond {
		t.Fatalf("послідовний час підозріло малий: %v", seq)
	}
	if conc > seq/2 {
		t.Fatalf("конкурентний підхід має бути значно швидшим: seq=%v conc=%v", seq, conc)
	}
}
