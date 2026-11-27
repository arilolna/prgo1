// HTTP URL Health Checker — практична робота № 1.
//
// Рівень 1: структури, інтерфейс, послідовне опитування.
// Рівень 2: горутини + sync.WaitGroup + sync.Mutex для спільної статистики.
// Рівень 3: канали результатів, горутина-координатор, порівняння продуктивності.
package main

import (
	"flag"
	"fmt"
	"net/http"
	"sync"
	"time"
)

// ---------------------------------------------------------------------------
// Рівень 1: модель даних, інтерфейс, HTTP-перевірка
// ---------------------------------------------------------------------------

// Result — результат опитування однієї адреси.
type Result struct {
	URL        string
	StatusCode int    // 0, якщо з'єднання не вдалося
	Status     string // наприклад "200 OK"
	Duration   time.Duration
	Err        error
}

// Checker абстрагує операцію перевірки ресурсу.
// Будь-який тип з методом Check(string) Result задовольняє інтерфейс неявно.
type Checker interface {
	Check(url string) Result
}

// HTTPChecker виконує перевірку через net/http із заданим таймаутом.
type HTTPChecker struct {
	client *http.Client
}

// NewHTTPChecker створює перевіряльник із таймаутом на весь запит.
func NewHTTPChecker(timeout time.Duration) *HTTPChecker {
	return &HTTPChecker{client: &http.Client{Timeout: timeout}}
}

// Check опитує url та вимірює тривалість запиту.
func (c *HTTPChecker) Check(url string) Result {
	start := time.Now()
	resp, err := c.client.Get(url)
	elapsed := time.Since(start)

	if err != nil {
		return Result{URL: url, Duration: elapsed, Err: err}
	}
	defer resp.Body.Close()

	return Result{
		URL:        url,
		StatusCode: resp.StatusCode,
		Status:     resp.Status,
		Duration:   elapsed,
	}
}

// runSequential опитує адреси по черзі в одному потоці.
func runSequential(c Checker, urls []string) ([]Result, time.Duration) {
	start := time.Now()
	results := make([]Result, 0, len(urls))
	for _, u := range urls {
		results = append(results, c.Check(u))
	}
	return results, time.Since(start)
}

// ---------------------------------------------------------------------------
// Підсумкова статистика
// ---------------------------------------------------------------------------

// Summary — агреговані лічильники (без синхронізації).
type Summary struct {
	Total       int // усього перевірено
	OK          int // відповідь зі статусом 200
	OtherStatus int // відповідь отримано, але статус не 200 (404, 500, ...)
	Errors      int // мережеві помилки (з'єднання не встановлено)
}

// Add враховує один результат.
func (s *Summary) Add(r Result) {
	s.Total++
	switch {
	case r.Err != nil:
		s.Errors++
	case r.StatusCode == http.StatusOK:
		s.OK++
	default:
		s.OtherStatus++
	}
}

// Connected — кількість успішних з'єднань (є HTTP-відповідь, незалежно від статусу).
func (s Summary) Connected() int { return s.OK + s.OtherStatus }

// SafeSummary — Summary, захищений м'ютексом для одночасного запису з горутин.
type SafeSummary struct {
	mu sync.Mutex
	s  Summary
}

// Add потокобезпечно додає результат (критична секція під Lock/Unlock).
func (ss *SafeSummary) Add(r Result) {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	ss.s.Add(r)
}

// Get повертає копію поточних значень.
func (ss *SafeSummary) Get() Summary {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	return ss.s
}

// ---------------------------------------------------------------------------
// Рівень 2: горутини + WaitGroup + Mutex
// ---------------------------------------------------------------------------

// runConcurrentMutex опитує всі адреси паралельно; спільні лічильники
// оновлюються під м'ютексом. onResult (може бути nil) викликається для кожного результату.
func runConcurrentMutex(c Checker, urls []string, onResult func(Result)) (Summary, time.Duration) {
	start := time.Now()

	var (
		wg    sync.WaitGroup
		stats SafeSummary
	)

	for _, u := range urls {
		wg.Add(1) // лічильник збільшується ДО запуску горутини
		go func(url string) { // url передається аргументом — без замикання змінної циклу
			defer wg.Done()
			res := c.Check(url)
			stats.Add(res)
			if onResult != nil {
				onResult(res)
			}
		}(u)
	}

	wg.Wait()
	return stats.Get(), time.Since(start)
}

// ---------------------------------------------------------------------------
// Рівень 3: канали
// ---------------------------------------------------------------------------

// runConcurrentChannel опитує адреси паралельно й збирає результати через канал.
// Горутини лише надсилають результати; підрахунок виконує одна горутина (викликач),
// тому м'ютекс не потрібен.
func runConcurrentChannel(c Checker, urls []string) ([]Result, time.Duration) {
	start := time.Now()

	resultsChan := make(chan Result, len(urls))
	var wg sync.WaitGroup

	for _, u := range urls {
		wg.Add(1)
		go func(url string) {
			defer wg.Done()
			resultsChan <- c.Check(url)
		}(u)
	}

	// Координатор: чекає всіх воркерів і лише тоді закриває канал.
	go func() {
		wg.Wait()
		close(resultsChan)
	}()

	results := make([]Result, 0, len(urls))
	for res := range resultsChan { // цикл завершиться після close()
		results = append(results, res)
	}
	return results, time.Since(start)
}

// ---------------------------------------------------------------------------
// Виведення
// ---------------------------------------------------------------------------

func printResult(r Result) {
	if r.Err != nil {
		fmt.Printf("-> %s: Помилка (%v) [час: %v]\n", r.URL, r.Err, r.Duration.Round(time.Millisecond))
		return
	}
	fmt.Printf("-> %s: Status %s [час: %v]\n", r.URL, r.Status, r.Duration.Round(time.Millisecond))
}

func printSummary(title string, s Summary, elapsed time.Duration) {
	fmt.Println("------------------------------------------")
	fmt.Println(title)
	fmt.Printf("- Усього перевірено адрес : %d\n", s.Total)
	fmt.Printf("- Успішних з'єднань       : %d (зі статусом 200: %d, інші статуси: %d)\n",
		s.Connected(), s.OK, s.OtherStatus)
	fmt.Printf("- Мережевих помилок       : %d\n", s.Errors)
	fmt.Printf("- Загальний час           : %v\n", elapsed.Round(time.Millisecond))
	fmt.Println("------------------------------------------")
}

func summarize(results []Result) Summary {
	var s Summary
	for _, r := range results {
		s.Add(r)
	}
	return s
}

func main() {
	timeout := flag.Duration("timeout", 5*time.Second, "таймаут одного HTTP-запиту")
	flag.Parse()

	urls := []string{
		"https://go.dev",
		"https://github.com",
		"https://httpbin.org/status/404",
		"https://www.wikipedia.org",
		"https://invalid-fake-host-test-12345.org",
	}

	// Перевіряльник використовується лише через інтерфейс Checker.
	var checker Checker = NewHTTPChecker(*timeout)

	fmt.Println("=== HTTP URL Health Checker ===")

	// --- Рівень 1 ---
	fmt.Println("\n[Рівень 1] Послідовна перевірка адрес...")
	seqResults, seqTime := runSequential(checker, urls)
	for _, r := range seqResults {
		printResult(r)
	}
	printSummary("ПІДСУМОК (послідовно):", summarize(seqResults), seqTime)

	// --- Рівень 2 ---
	fmt.Println("\n[Рівень 2] Конкурентна перевірка: горутини + WaitGroup + Mutex...")
	mutexSummary, mutexTime := runConcurrentMutex(checker, urls, printResult)
	printSummary("ПІДСУМОК (горутини + Mutex):", mutexSummary, mutexTime)

	// --- Рівень 3 ---
	fmt.Println("\n[Рівень 3] Конкурентна перевірка: канали...")
	chanResults, chanTime := runConcurrentChannel(checker, urls)
	for _, r := range chanResults {
		printResult(r)
	}
	printSummary("ПІДСУМОК (канали):", summarize(chanResults), chanTime)

	// --- Порівняння ---
	fmt.Println("\n=== ПОРІВНЯННЯ ПРОДУКТИВНОСТІ ===")
	fmt.Printf("Послідовно        : %v\n", seqTime.Round(time.Millisecond))
	fmt.Printf("Горутини + Mutex  : %v\n", mutexTime.Round(time.Millisecond))
	fmt.Printf("Канали            : %v\n", chanTime.Round(time.Millisecond))
	if chanTime > 0 {
		fmt.Printf("Прискорення (послідовно / канали): %.2fx\n", float64(seqTime)/float64(chanTime))
	}
}
