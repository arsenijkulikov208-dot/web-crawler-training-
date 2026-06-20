package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"
	"golang.org/x/net/html"
)

type Page struct {
	URL   *url.URL
	links []*url.URL
	Depth int
}

type Crawler struct {
	client   *http.Client
	visited  map[string]bool
	mu       sync.Mutex
	maxDepth int
	sem      chan struct{}
	wg       sync.WaitGroup
}

func NewCrawler(maxDepth, maxConcurrency int) *Crawler {
	return &Crawler{
		client: &http.Client{
			Timeout: 10 * time.Second,
			CheckRedirect: func(req *http.Request, via []*http.Request) error {
				if len(via) >= 3 {
					return fmt.Errorf("too many redirects")
				}
				return nil
			},
		},
		visited:  make(map[string]bool),
		maxDepth: maxDepth,
		sem:      make(chan struct{}, maxConcurrency),
	}
}

func (c *Crawler) fetch(u *url.URL) ([]byte, error) {
	req, err := http.NewRequest("GET", u.String(), nil)
	if err != nil {
		return nil, err
	}

	req.Header.Set("User-Agent", "MyStudyCrawler/1.0")

	resp, err := c.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("no HTML: %s", resp.Status)
	}

	limitReader := io.LimitReader(resp.Body, 10<<20)
	return io.ReadAll(limitReader)
}

func extractLinks(base *url.URL, body io.Reader) ([]*url.URL, error) {
	var links []*url.URL
	tokenizer := html.NewTokenizer(body)

	for {
		tt := tokenizer.Next()

		if tt == html.ErrorToken {
			err := tokenizer.Err()
			if err == io.EOF {
				break
			}
			return nil, err
		}

		if tt != html.StartTagToken && tt != html.SelfClosingTagToken {
			continue
		}

		token := tokenizer.Token()
		if token.Data != "a" && token.Data != "link" {
			continue
		}

		for _, attr := range token.Attr {
			if attr.Key == "href" {
				parsed, err := url.Parse(attr.Val)
				if err != nil {
					continue
				}

				absolute := base.ResolveReference(parsed)

				if absolute.Scheme == "http" || absolute.Scheme == "https" {
					links = append(links, absolute)
				}
			}
		}
	}

	return links, nil
}

func normalizeURL(u *url.URL) string {
	u.Fragment = ""
	q := u.Query()
	q.Del("utm_source")
	q.Del("utm_medium")
	u.RawQuery = q.Encode()
	u.Path = strings.TrimRight(u.Path, "/")

	return u.String()
}

func (c *Crawler) Crawl(ctx context.Context, startURL *url.URL) {
	c.wg.Add(1)
	go c.crawl(ctx, startURL, 0)
	c.wg.Wait()
}

func (c *Crawler) crawl(ctx context.Context, u *url.URL, depth int) {
	defer c.wg.Done()

	if depth > c.maxDepth {
		return
	}

	key := normalizeURL(u)
	c.mu.Lock()
	if c.visited[key] {
		c.mu.Unlock()
		return
	}
	c.visited[key] = true
	c.mu.Unlock()

	select {
	case c.sem <- struct{}{}:
		defer func() { <-c.sem }()
	case <-ctx.Done():
		return
	}

	slog.Info("download", "url", u.String(), "depth", depth)
	body, err := c.fetch(u)
	if err != nil {
		slog.Warn("download error", "url", u.String(), "error", err)
		return
	}

	links, err := extractLinks(u, bytes.NewReader(body))
	if err != nil {
		slog.Warn("parse error", "url", u.String(), "error", err)
		return
	}

	for _, link := range links {
		if link.Host != u.Host {
			continue
		}

		c.wg.Add(1)
		go c.crawl(ctx, link, depth+1)
	}
}

func SetupContext() (context.Context, context.CancelFunc) {
	ctx, cancelTimeout := context.WithTimeout(context.Background(), 30*time.Second)
	ctx, stopSignals := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)

	return ctx, func() {
		cancelTimeout()
		stopSignals()
	}
}

func main() {
	ctx, cancel := SetupContext()
	defer cancel()

	startURL, err := url.Parse("https://example.com")
	if err != nil {
		slog.Error("Invalid start URL", "error", err)
		os.Exit(1)
	}

	crawler := NewCrawler(3, 10)

	slog.Info("Start of the crawler...", "start_url", startURL.String())

	crawler.Crawl(ctx, startURL)

	crawler.mu.Lock()
	totalVisited := len(crawler.visited)
	crawler.mu.Unlock()

	slog.Info("Page download completed successfully",
		"total_visited", totalVisited)
}