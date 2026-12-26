package iggy

import (
	"errors"
	"net"
	"net/url"
	"strconv"
	"strings"
)

const DefaultPort = 8090

type Config struct {
	Host     string
	Port     int
	Username string
	Password string
	Stream   string
	GroupID  string
}

func (c *Config) GetIngestrURI() (string, error) {
	host := strings.TrimSpace(c.Host)
	username := strings.TrimSpace(c.Username)
	stream := strings.TrimSpace(c.Stream)
	port := c.Port
	if port == 0 {
		port = DefaultPort
	}

	switch {
	case host == "":
		return "", errors.New("iggy: host must be provided")
	case port < 0 || port > 65535:
		return "", errors.New("iggy: port must be between 1 and 65535")
	case username == "":
		return "", errors.New("iggy: username must be provided")
	case c.Password == "":
		return "", errors.New("iggy: password must be provided")
	case stream == "":
		return "", errors.New("iggy: stream must be provided")
	}

	params := url.Values{}
	params.Set("stream", stream)
	if groupID := strings.TrimSpace(c.GroupID); groupID != "" {
		params.Set("group_id", groupID)
	}

	u := url.URL{
		Scheme:   "iggy",
		User:     url.UserPassword(username, c.Password),
		Host:     net.JoinHostPort(host, strconv.Itoa(port)),
		RawQuery: params.Encode(),
	}

	return u.String(), nil
}
