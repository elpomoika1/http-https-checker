package main

import (
	"bufio"
	"crypto/tls"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

var (
	input        = flag.String("i", "", "file with input")
	output       = flag.String("o", "", "file for output")
	skippedCodes = flag.String("codes", "", "Status codes that have to skipped")
	workers      = flag.Int("w", 200, "number of parallel workers")
)

type SiteChecker struct {
	Sites   []string
	Results []Result
	Timeout time.Duration
	Skipped []int
	Mutex   sync.RWMutex
	Client  *http.Client
}

type Result struct {
	Site       string
	StatusCode int
}

func main() {
	flag.Parse()

	sc := NewSiteChecker(3*time.Second, parseCodes(*skippedCodes))

	if err := sc.LoadSites(*input); err != nil {
		log.Fatal(err)
	}

	sc.Run(*workers)

	if err := sc.WriteResults(); err != nil {
		log.Fatal(err)
	}
}

func (sc *SiteChecker) Run(workerCount int) {
	tasks := make(chan string, workerCount)
	var wg sync.WaitGroup

	for range workerCount {
		wg.Go(func() {
			for site := range tasks {
				sc.CheckSite(site)
			}
		})
	}

	for _, site := range sc.Sites {
		tasks <- site
	}
	close(tasks)

	wg.Wait()
}

func (sc *SiteChecker) LoadSites(filePath string) error {
	file, err := os.Open(*input)
	if err != nil {
		return err
	}
	defer file.Close()

	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		sc.Sites = append(sc.Sites, scanner.Text())
	}

	return scanner.Err()
}

func (sc *SiteChecker) CheckSite(site string) {
	urls := []string{"https://" + site, "http://" + site}

	for _, url := range urls {
		resp, err := sc.Client.Get(url)
		if err == nil {
			resp.Body.Close()

			if shouldSkip(resp.StatusCode, sc.Skipped) {
				return
			}

			log.Printf("[WORK] server %s responding with code %d\n", site, resp.StatusCode)
			sc.Mutex.Lock()
			r := Result{
				Site:       site,
				StatusCode: resp.StatusCode,
			}
			sc.Results = append(sc.Results, r)
			sc.Mutex.Unlock()

			return
		}
	}

	log.Printf("[DOWN] server %s is down\n", site)
}

func (sc *SiteChecker) WriteResults() error {
	outputfile, err := os.Create(*output)
	if err != nil {
		return err
	}
	defer outputfile.Close()

	for _, result := range sc.Results {
		line := fmt.Sprintf("%s %d \n", result.Site, result.StatusCode)
		if _, err := outputfile.WriteString(line); err != nil {
			return err
		}
	}

	return nil
}

func shouldSkip(code int, skipped []int) bool {
	return slices.Contains(skipped, code)
}

func parseCodes(raw string) []int {
	if raw == "" {
		return nil
	}

	parts := strings.Split(raw, ",")
	out := make([]int, 0, len(parts))

	for _, p := range parts {
		n, err := strconv.Atoi(strings.TrimSpace(p))
		if err == nil {
			out = append(out, n)
		}
	}
	return out
}

func NewSiteChecker(timeout time.Duration, skipped []int) *SiteChecker {
	tr := http.Transport{
		MaxIdleConns:       10,
		TLSClientConfig:    &tls.Config{InsecureSkipVerify: true},
		DisableCompression: true,
	}

	return &SiteChecker{
		Timeout: timeout,
		Skipped: skipped,
		Client: &http.Client{
			Timeout:   timeout,
			Transport: &tr,
		},
	}
}
