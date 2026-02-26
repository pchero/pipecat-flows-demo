package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"time"

	"github.com/gorilla/websocket"
)

const (
	ariBaseURL = "http://localhost:8088/ari"
	ariWSURL   = "ws://localhost:8088/ari/events"
	ariUser    = "hamsai"
	ariApp     = "hamsai"
)

func getARIPassword() string {
	if v := os.Getenv("ARI_PASSWORD"); v != "" {
		return v
	}
	return "hamsai123"
}

type ARIEvent struct {
	Type    string     `json:"type"`
	Channel ARIChannel `json:"channel,omitempty"`
}

type ARIChannel struct {
	ID     string    `json:"id"`
	Name   string    `json:"name"`
	State  string    `json:"state"`
	Caller ARICaller `json:"caller,omitempty"`
}

type ARICaller struct {
	Name   string `json:"name"`
	Number string `json:"number"`
}

type ARIExternalMediaResponse struct {
	ID          string            `json:"id"`
	Name        string            `json:"name"`
	State       string            `json:"state"`
	ChannelVars map[string]string `json:"channelvars,omitempty"`
}

type ARIBridgeResponse struct {
	ID string `json:"id"`
}

type ARIClient struct {
	baseURL  string
	user     string
	password string
}

func NewARIClient() *ARIClient {
	return &ARIClient{
		baseURL:  ariBaseURL,
		user:     ariUser,
		password: getARIPassword(),
	}
}

func (c *ARIClient) ConnectEvents(ctx context.Context) (*websocket.Conn, error) {
	u, _ := url.Parse(ariWSURL)
	q := u.Query()
	q.Set("app", ariApp)
	q.Set("api_key", fmt.Sprintf("%s:%s", c.user, c.password))
	u.RawQuery = q.Encode()

	dialer := websocket.Dialer{}
	conn, _, err := dialer.DialContext(ctx, u.String(), nil)
	if err != nil {
		return nil, fmt.Errorf("ari websocket dial: %w", err)
	}
	return conn, nil
}

func (c *ARIClient) CreateExternalMedia(ctx context.Context) (*ARIExternalMediaResponse, error) {
	body := map[string]string{
		"app":             ariApp,
		"external_host":   "INCOMING",
		"encapsulation":   "none",
		"transport":       "websocket",
		"connection_type": "server",
		"format":          "slin16",
		"direction":       "both",
	}
	reqURL := fmt.Sprintf("%s/channels/externalMedia", c.baseURL)
	return doARIPost[ARIExternalMediaResponse](ctx, c, reqURL, body)
}

func (c *ARIClient) ConnectAsteriskWS(ctx context.Context, connectionID string) (*websocket.Conn, error) {
	mediaURI := fmt.Sprintf("ws://localhost:8088/media/%s", connectionID)
	dialer := websocket.Dialer{}
	conn, _, err := dialer.DialContext(ctx, mediaURI, nil)
	if err != nil {
		return nil, fmt.Errorf("asterisk media ws dial %s: %w", mediaURI, err)
	}

	// Wait for MEDIA_START text message
	conn.SetReadDeadline(time.Now().Add(10 * time.Second))
	msgType, _, err := conn.ReadMessage()
	if err != nil {
		conn.Close()
		return nil, fmt.Errorf("waiting for MEDIA_START: %w", err)
	}
	conn.SetReadDeadline(time.Time{})

	if msgType != websocket.TextMessage {
		conn.Close()
		return nil, fmt.Errorf("expected text message for MEDIA_START, got type %d", msgType)
	}

	return conn, nil
}

func (c *ARIClient) CreateBridge(ctx context.Context) (*ARIBridgeResponse, error) {
	params := url.Values{}
	params.Set("type", "mixing")
	reqURL := fmt.Sprintf("%s/bridges?%s", c.baseURL, params.Encode())
	return doARIPost[ARIBridgeResponse](ctx, c, reqURL, nil)
}

func (c *ARIClient) AddChannelToBridge(ctx context.Context, bridgeID, channelID string) error {
	params := url.Values{}
	params.Set("channel", channelID)
	reqURL := fmt.Sprintf("%s/bridges/%s/addChannel?%s", c.baseURL, bridgeID, params.Encode())
	_, err := doARIPost[json.RawMessage](ctx, c, reqURL, nil)
	return err
}

func (c *ARIClient) AnswerChannel(ctx context.Context, channelID string) error {
	reqURL := fmt.Sprintf("%s/channels/%s/answer", c.baseURL, channelID)
	_, err := doARIPost[json.RawMessage](ctx, c, reqURL, nil)
	return err
}

func (c *ARIClient) HangupChannel(ctx context.Context, channelID string) error {
	reqURL := fmt.Sprintf("%s/channels/%s", c.baseURL, channelID)
	req, err := http.NewRequestWithContext(ctx, "DELETE", reqURL, nil)
	if err != nil {
		return err
	}
	req.SetBasicAuth(c.user, c.password)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("ari DELETE %s: %s %s", reqURL, resp.Status, string(body))
	}
	return nil
}

func (c *ARIClient) DeleteBridge(ctx context.Context, bridgeID string) error {
	reqURL := fmt.Sprintf("%s/bridges/%s", c.baseURL, bridgeID)
	req, err := http.NewRequestWithContext(ctx, "DELETE", reqURL, nil)
	if err != nil {
		return err
	}
	req.SetBasicAuth(c.user, c.password)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("ari DELETE bridge %s: %s %s", bridgeID, resp.Status, string(body))
	}
	return nil
}

func doARIPost[T any](ctx context.Context, c *ARIClient, reqURL string, body any) (*T, error) {
	var reqBody io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			return nil, err
		}
		reqBody = bytes.NewReader(data)
	}

	req, err := http.NewRequestWithContext(ctx, "POST", reqURL, reqBody)
	if err != nil {
		return nil, err
	}
	req.SetBasicAuth(c.user, c.password)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("ari POST %s: %w", reqURL, err)
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}

	if resp.StatusCode >= 300 {
		return nil, fmt.Errorf("ari POST %s: %s %s", reqURL, resp.Status, string(respBody))
	}

	if len(respBody) == 0 {
		var zero T
		return &zero, nil
	}

	var result T
	if err := json.Unmarshal(respBody, &result); err != nil {
		return nil, fmt.Errorf("ari unmarshal: %w (body: %s)", err, string(respBody))
	}
	return &result, nil
}

func ReadARIEvents(ctx context.Context, conn *websocket.Conn, handler func(ARIEvent)) {
	for {
		if ctx.Err() != nil {
			return
		}
		_, data, err := conn.ReadMessage()
		if err != nil {
			if websocket.IsCloseError(err, websocket.CloseNormalClosure, websocket.CloseGoingAway) {
				log.Println("ARI WebSocket closed normally")
			} else {
				log.Printf("ARI WebSocket read error: %v", err)
			}
			return
		}

		var event ARIEvent
		if err := json.Unmarshal(data, &event); err != nil {
			log.Printf("ARI event unmarshal error: %v", err)
			continue
		}
		handler(event)
	}
}
