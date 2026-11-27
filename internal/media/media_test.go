package media

import (
	"errors"
	"strings"
	"testing"
)

type fakeResponse struct {
	status int
	body   string
}

func fakeFetcher(routes map[string]fakeResponse) Fetcher {
	return func(url, _ string) (Response, error) {
		for prefix, resp := range routes {
			if strings.HasPrefix(url, prefix) {
				return Response{StatusCode: resp.status, Body: []byte(resp.body)}, nil
			}
		}
		return Response{}, errors.New("not found: " + url)
	}
}

func tagOf(checker Checker, routes map[string]fakeResponse) Result {
	return checker(fakeFetcher(routes))
}

func TestCheckOpenAI(t *testing.T) {
	got := tagOf(checkOpenAI, map[string]fakeResponse{
		"https://api.openai.com/compliance/cookie_requirements": {status: 200, body: `{"require": false}`},
		"https://chat.openai.com/cdn-cgi/trace":                 {status: 200, body: "ip=1.2.3.4\nloc=US\n"},
	})
	if got.Tag != "GPT-US" || !got.Checked {
		t.Fatalf("openai unlocked: got %+v, want GPT-US checked", got)
	}

	blocked := tagOf(checkOpenAI, map[string]fakeResponse{
		"https://api.openai.com/compliance/cookie_requirements": {status: 200, body: `{"error":"unsupported_country"}`},
	})
	if blocked.Tag != "" || !blocked.Checked {
		t.Fatalf("openai blocked: got %+v, want empty checked", blocked)
	}
}

func TestCheckNetflix(t *testing.T) {
	fast := tagOf(checkNetflix, map[string]fakeResponse{
		"https://api.fast.com/netflix/speedtest/v2": {status: 200, body: `{"targets":[{"location":{"country":"jp"}}]}`},
	})
	if fast.Tag != "NF-JP" || !fast.Checked {
		t.Fatalf("netflix fast: got %+v, want NF-JP checked", fast)
	}

	banned := tagOf(checkNetflix, map[string]fakeResponse{
		"https://api.fast.com/netflix/speedtest/v2": {status: 403},
	})
	if banned.Tag != "" || !banned.Checked {
		t.Fatalf("netflix banned: got %+v, want empty checked", banned)
	}

	originalOnly := tagOf(checkNetflix, map[string]fakeResponse{
		"https://api.fast.com/netflix/speedtest/v2": {status: 500},
		"https://www.netflix.com/title/81280792":    {status: 404},
		"https://www.netflix.com/title/70143836":    {status: 200},
	})
	if originalOnly.Tag != "NF" || !originalOnly.Checked {
		t.Fatalf("netflix originals: got %+v, want NF checked", originalOnly)
	}
}

func TestCheckDisney(t *testing.T) {
	got := tagOf(checkDisney, map[string]fakeResponse{
		"https://www.disneyplus.com/": {status: 200, body: `{"region":"de"}`},
	})
	if got.Tag != "D+-DE" || !got.Checked {
		t.Fatalf("disney: got %+v, want D+-DE checked", got)
	}
}

func TestCheckYouTube(t *testing.T) {
	got := tagOf(checkYouTube, map[string]fakeResponse{
		"https://www.youtube.com/premium": {
			status: 200,
			body:   `<span>YouTube Premium</span><script>{"INNERTUBE_CONTEXT_GL":"JP"}</script>`,
		},
	})
	if got.Tag != "YT-JP" || !got.Checked {
		t.Fatalf("youtube: got %+v, want YT-JP checked", got)
	}

	blocked := tagOf(checkYouTube, map[string]fakeResponse{
		"https://www.youtube.com/premium": {status: 200, body: `Premium is not available in your country`},
	})
	if blocked.Tag != "" || !blocked.Checked {
		t.Fatalf("youtube blocked: got %+v, want empty checked", blocked)
	}
}

func TestCheckClaude(t *testing.T) {
	ok := tagOf(checkClaude, map[string]fakeResponse{
		"https://claude.ai/cdn-cgi/trace": {status: 200, body: "loc=US\n"},
	})
	if ok.Tag != "CL-US" || !ok.Checked {
		t.Fatalf("claude: got %+v, want CL-US checked", ok)
	}

	blocked := tagOf(checkClaude, map[string]fakeResponse{
		"https://claude.ai/cdn-cgi/trace": {status: 200, body: "loc=CN\n"},
	})
	if blocked.Tag != "" || !blocked.Checked {
		t.Fatalf("claude blocked: got %+v, want empty checked", blocked)
	}
}

func TestCheckTikTok(t *testing.T) {
	got := tagOf(checkTikTok, map[string]fakeResponse{
		"https://www.tiktok.com/": {status: 200, body: `{"region":"us-west"}`},
	})
	if got.Tag != "TK-US" || !got.Checked {
		t.Fatalf("tiktok: got %+v, want TK-US checked", got)
	}

	blocked := tagOf(checkTikTok, map[string]fakeResponse{
		"https://www.tiktok.com/": {status: 403},
	})
	if blocked.Tag != "" || !blocked.Checked {
		t.Fatalf("tiktok blocked: got %+v, want empty checked", blocked)
	}
}

func TestCheckSpotify(t *testing.T) {
	got := tagOf(checkSpotify, map[string]fakeResponse{
		"https://www.spotify.com/api/content/v1/country-selector": {status: 200, body: `{"countryCode":"GB"}`},
	})
	if got.Tag != "SP-GB" || !got.Checked {
		t.Fatalf("spotify: got %+v, want SP-GB checked", got)
	}
}

func TestUncheckedOnNetworkError(t *testing.T) {
	got := tagOf(checkClaude, nil)
	if got.Checked {
		t.Fatalf("network failure must be unchecked, got %+v", got)
	}
}
