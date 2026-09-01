// ============================================================================
// Web Tools - Search and Fetch
// ============================================================================
// Provides web_search (SearXNG + DDG fallback) and fetch_url tools

package core

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strings"
	"time"
)

// ============================================================================
// Configuration
// ============================================================================

// WebToolsConfig holds configuration for web tools
type WebToolsConfig struct {
	SearXNGURL    string        // SearXNG instance URL (default: http://localhost:8888)
	DDGEnabled    bool          // Enable DuckDuckGo fallback
	FetchMaxSize  int64         // Max bytes to fetch (default: 100KB)
	FetchTimeout  time.Duration // Fetch timeout (default: 10s)
	SearchTimeout time.Duration // Search timeout (default: 15s)
	UserAgent     string        // User agent for requests
}

// DefaultWebToolsConfig returns sensible defaults
func DefaultWebToolsConfig() WebToolsConfig {
	searxngURL := os.Getenv("SEARXNG_URL")
	if searxngURL == "" {
		searxngURL = "http://localhost:8888"
	}

	return WebToolsConfig{
		SearXNGURL:    searxngURL,
		DDGEnabled:    true,
		FetchMaxSize:  100 * 1024, // 100KB
		FetchTimeout:  10 * time.Second,
		SearchTimeout: 15 * time.Second,
		UserAgent:     "AgentGO/1.0",
	}
}

// ============================================================================
// Search Result Types
// ============================================================================

// SearchResult represents a single search result
type SearchResult struct {
	Title   string `json:"title"`
	URL     string `json:"url"`
	Snippet string `json:"snippet"`
	Source  string `json:"source"` // Engine that returned this result
}

// SearchResponse represents the full search response
type SearchResponse struct {
	Query   string         `json:"query"`
	Results []SearchResult `json:"results"`
	Error   string         `json:"error,omitempty"`
}

// ============================================================================
// Web Search Implementation
// ============================================================================

// WebSearch searches the web using SearXNG with DDG fallback
func WebSearch(ctx context.Context, query string, maxResults int, config WebToolsConfig) (*SearchResponse, error) {
	if maxResults <= 0 {
		maxResults = 5
	}
	if maxResults > 10 {
		maxResults = 10
	}

	// Try SearXNG first
	results, err := searchSearXNG(ctx, query, maxResults, config)
	if err == nil && len(results) > 0 {
		return &SearchResponse{
			Query:   query,
			Results: results,
		}, nil
	}

	// Fallback to DuckDuckGo if enabled
	if config.DDGEnabled {
		results, err = searchDDG(ctx, query, maxResults, config)
		if err == nil && len(results) > 0 {
			return &SearchResponse{
				Query:   query,
				Results: results,
			}, nil
		}
	}

	// Return error if both failed
	if err != nil {
		return &SearchResponse{
			Query: query,
			Error: fmt.Sprintf("search failed: %v", err),
		}, err
	}

	return &SearchResponse{
		Query:   query,
		Results: []SearchResult{},
	}, nil
}

// searchSearXNG searches using a SearXNG instance
func searchSearXNG(ctx context.Context, query string, maxResults int, config WebToolsConfig) ([]SearchResult, error) {
	// Build URL
	searchURL := fmt.Sprintf("%s/search?q=%s&format=json",
		strings.TrimSuffix(config.SearXNGURL, "/"),
		url.QueryEscape(query))

	// Create request with timeout
	ctx, cancel := context.WithTimeout(ctx, config.SearchTimeout)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, "GET", searchURL, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to create request: %w", err)
	}
	req.Header.Set("User-Agent", config.UserAgent)

	// Execute request
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("SearXNG request failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("SearXNG returned status %d", resp.StatusCode)
	}

	// Parse response
	var searxResp struct {
		Results []struct {
			Title   string   `json:"title"`
			URL     string   `json:"url"`
			Content string   `json:"content"`
			Engines []string `json:"engines"`
		} `json:"results"`
	}

	if err := json.NewDecoder(resp.Body).Decode(&searxResp); err != nil {
		return nil, fmt.Errorf("failed to parse SearXNG response: %w", err)
	}

	// Convert to our format
	results := make([]SearchResult, 0, maxResults)
	for i, r := range searxResp.Results {
		if i >= maxResults {
			break
		}
		source := "searxng"
		if len(r.Engines) > 0 {
			source = r.Engines[0]
		}
		results = append(results, SearchResult{
			Title:   r.Title,
			URL:     r.URL,
			Snippet: truncateString(r.Content, 300),
			Source:  source,
		})
	}

	return results, nil
}

// searchDDG searches using DuckDuckGo Instant Answers API
func searchDDG(ctx context.Context, query string, maxResults int, config WebToolsConfig) ([]SearchResult, error) {
	// DuckDuckGo Instant Answers API
	searchURL := fmt.Sprintf("https://api.duckduckgo.com/?q=%s&format=json&no_html=1&skip_disambig=1",
		url.QueryEscape(query))

	ctx, cancel := context.WithTimeout(ctx, config.SearchTimeout)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, "GET", searchURL, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to create DDG request: %w", err)
	}
	req.Header.Set("User-Agent", config.UserAgent)

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("DDG request failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("DDG returned status %d", resp.StatusCode)
	}

	var ddgResp struct {
		Abstract       string `json:"Abstract"`
		AbstractSource string `json:"AbstractSource"`
		AbstractURL    string `json:"AbstractURL"`
		RelatedTopics  []struct {
			Text     string `json:"Text"`
			FirstURL string `json:"FirstURL"`
		} `json:"RelatedTopics"`
	}

	if err := json.NewDecoder(resp.Body).Decode(&ddgResp); err != nil {
		return nil, fmt.Errorf("failed to parse DDG response: %w", err)
	}

	results := make([]SearchResult, 0, maxResults)

	// Add abstract if present
	if ddgResp.Abstract != "" && ddgResp.AbstractURL != "" {
		results = append(results, SearchResult{
			Title:   ddgResp.AbstractSource,
			URL:     ddgResp.AbstractURL,
			Snippet: truncateString(ddgResp.Abstract, 300),
			Source:  "duckduckgo",
		})
	}

	// Add related topics
	for _, topic := range ddgResp.RelatedTopics {
		if len(results) >= maxResults {
			break
		}
		if topic.FirstURL != "" && topic.Text != "" {
			results = append(results, SearchResult{
				Title:   extractTitle(topic.Text),
				URL:     topic.FirstURL,
				Snippet: truncateString(topic.Text, 300),
				Source:  "duckduckgo",
			})
		}
	}

	return results, nil
}

// ============================================================================
// URL Fetch Implementation
// ============================================================================

// FetchURLResponse represents the response from fetching a URL
type FetchURLResponse struct {
	URL          string `json:"url"`
	Title        string `json:"title,omitempty"`
	Content      string `json:"content"`
	ContentType  string `json:"content_type"`
	BytesFetched int    `json:"bytes_fetched"`
	Truncated    bool   `json:"truncated"`
	Error        string `json:"error,omitempty"`
}

// FetchURL fetches content from a URL with restrictions
func FetchURL(ctx context.Context, targetURL string, config WebToolsConfig) (*FetchURLResponse, error) {
	// Validate URL
	parsed, err := url.Parse(targetURL)
	if err != nil {
		return nil, fmt.Errorf("invalid URL: %w", err)
	}

	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return nil, fmt.Errorf("only http and https URLs are supported")
	}

	// Create request with timeout
	ctx, cancel := context.WithTimeout(ctx, config.FetchTimeout)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, "GET", targetURL, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to create request: %w", err)
	}
	req.Header.Set("User-Agent", config.UserAgent)
	req.Header.Set("Accept", "text/html,text/plain,application/json")

	// Execute request
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("fetch failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return &FetchURLResponse{
			URL:   targetURL,
			Error: fmt.Sprintf("HTTP %d: %s", resp.StatusCode, resp.Status),
		}, fmt.Errorf("HTTP %d", resp.StatusCode)
	}

	// Read with size limit
	limitedReader := io.LimitReader(resp.Body, config.FetchMaxSize+1)
	body, err := io.ReadAll(limitedReader)
	if err != nil {
		return nil, fmt.Errorf("failed to read response: %w", err)
	}

	truncated := len(body) > int(config.FetchMaxSize)
	if truncated {
		body = body[:config.FetchMaxSize]
	}

	contentType := resp.Header.Get("Content-Type")
	content := string(body)

	// Extract readable text from HTML
	if strings.Contains(contentType, "text/html") {
		content = extractTextFromHTML(content)
	}

	// Extract title if HTML
	title := ""
	if strings.Contains(contentType, "text/html") {
		title = extractHTMLTitle(string(body))
	}

	return &FetchURLResponse{
		URL:          targetURL,
		Title:        title,
		Content:      truncateString(content, 50000), // 50K chars max
		ContentType:  contentType,
		BytesFetched: len(body),
		Truncated:    truncated,
	}, nil
}

// ============================================================================
// Helpers
// ============================================================================

func truncateString(s string, maxLen int) string {
	if len(s) <= maxLen {
		return s
	}
	return s[:maxLen] + "..."
}

func extractTitle(text string) string {
	// DDG format is often "Title - Description"
	if idx := strings.Index(text, " - "); idx > 0 && idx < 100 {
		return text[:idx]
	}
	return truncateString(text, 80)
}

// extractTextFromHTML strips HTML tags and extracts readable text
func extractTextFromHTML(html string) string {
	// Remove script and style tags with content
	scriptRe := regexp.MustCompile(`(?is)<script[^>]*>.*?</script>`)
	html = scriptRe.ReplaceAllString(html, "")

	styleRe := regexp.MustCompile(`(?is)<style[^>]*>.*?</style>`)
	html = styleRe.ReplaceAllString(html, "")

	// Remove all HTML tags
	tagRe := regexp.MustCompile(`<[^>]+>`)
	text := tagRe.ReplaceAllString(html, " ")

	// Decode common HTML entities
	text = strings.ReplaceAll(text, "&nbsp;", " ")
	text = strings.ReplaceAll(text, "&amp;", "&")
	text = strings.ReplaceAll(text, "&lt;", "<")
	text = strings.ReplaceAll(text, "&gt;", ">")
	text = strings.ReplaceAll(text, "&quot;", "\"")
	text = strings.ReplaceAll(text, "&#39;", "'")

	// Normalize whitespace
	spaceRe := regexp.MustCompile(`\s+`)
	text = spaceRe.ReplaceAllString(text, " ")

	return strings.TrimSpace(text)
}

// extractHTMLTitle extracts the title from HTML
func extractHTMLTitle(html string) string {
	titleRe := regexp.MustCompile(`(?is)<title[^>]*>([^<]+)</title>`)
	matches := titleRe.FindStringSubmatch(html)
	if len(matches) >= 2 {
		return strings.TrimSpace(matches[1])
	}
	return ""
}
