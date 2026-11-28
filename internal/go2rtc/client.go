package go2rtc

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// Client fetches runtime state and stream metrics from a go2rtc HTTP API.
type Client struct {
	baseURL    string
	httpClient *http.Client
}

// NewClient creates a new go2rtc API client targeting baseURL with the given timeout.
func NewClient(baseURL string, timeout time.Duration) *Client {
	return &Client{
		baseURL: strings.TrimRight(baseURL, "/"),
		httpClient: &http.Client{
			Timeout: timeout,
		},
	}
}

// GetInfo fetches go2rtc version and revision metadata from GET /api.
func (c *Client) GetInfo(ctx context.Context) (Info, error) {
	var info Info
	if err := c.getJSON(ctx, "/api", &info); err != nil {
		return Info{}, err
	}
	return info, nil
}

// GetStreams fetches all configured and active streams from GET /api/streams.
func (c *Client) GetStreams(ctx context.Context) (map[string]Stream, error) {
	var streams map[string]Stream
	if err := c.getJSON(ctx, "/api/streams", &streams); err != nil {
		return nil, err
	}
	return streams, nil
}

func (c *Client) getJSON(ctx context.Context, path string, dst any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+path, nil)
	if err != nil {
		return fmt.Errorf("create request %s: %w", path, err)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("request %s: %w", path, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("unexpected status %d from %s: %s", resp.StatusCode, path, strings.TrimSpace(string(body)))
	}

	if err := json.NewDecoder(resp.Body).Decode(dst); err != nil {
		return fmt.Errorf("decode %s: %w", path, err)
	}
	return nil
}
