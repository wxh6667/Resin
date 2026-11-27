// Package media contains lightweight media-unlock detectors that run through a
// node's outbound. Each detector is a pure function over a Fetcher so it can be
// unit-tested without a real proxy.
package media

import (
	"bytes"
	"encoding/json"
	"regexp"
	"strings"
)

// Response is the minimal HTTP response a detector needs.
type Response struct {
	StatusCode int
	Body       []byte
}

// Fetcher performs an HTTP GET through a node outbound. It must not treat
// non-2xx statuses as errors; detectors inspect StatusCode themselves.
type Fetcher func(url, userAgent string) (Response, error)

const browserUA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36"

// Result is one platform check outcome. Checked is true when the detector got
// at least one HTTP response; an unchecked result must not overwrite previous
// labels because the node may simply have failed to connect.
type Result struct {
	Tag     string
	Checked bool
}

// Checker returns the platform tag when unlocked.
type Checker func(Fetcher) Result

// Checkers is the supported platform registry. Unknown platform names in
// configuration are rejected by the control plane.
var Checkers = map[string]Checker{
	"openai":  checkOpenAI,
	"netflix": checkNetflix,
	"disney":  checkDisney,
	"youtube": checkYouTube,
	"claude":  checkClaude,
	"tiktok":  checkTikTok,
	"spotify": checkSpotify,
}

// Platforms returns the supported platform names in a stable order.
func Platforms() []string {
	return []string{"openai", "netflix", "disney", "youtube", "claude", "tiktok", "spotify"}
}

var traceRegionRe = regexp.MustCompile(`loc=([A-Z]{2})`)

// traceRegion returns the Cloudflare trace country and whether a response was
// received. ok=false means the request itself failed.
func traceRegion(f Fetcher, url string) (region string, ok bool) {
	res, err := f(url, browserUA)
	if err != nil {
		return "", false
	}
	if res.StatusCode != 200 {
		return "", true
	}
	match := traceRegionRe.FindSubmatch(res.Body)
	if len(match) < 2 {
		return "", true
	}
	return string(match[1]), true
}

func getStatus(f Fetcher, url string) (status int, ok bool) {
	res, err := f(url, browserUA)
	if err != nil {
		return 0, false
	}
	return res.StatusCode, true
}

func checkOpenAI(f Fetcher) Result {
	res, err := f("https://api.openai.com/compliance/cookie_requirements", browserUA)
	if err == nil {
		if res.StatusCode >= 200 && res.StatusCode < 300 &&
			!bytes.Contains(bytes.ToLower(res.Body), []byte("unsupported_country")) {
			if region, _ := traceRegion(f, "https://chat.openai.com/cdn-cgi/trace"); region != "" {
				return Result{Tag: "GPT-" + region, Checked: true}
			}
			return Result{Tag: "GPT", Checked: true}
		}
		return Result{Checked: true}
	}
	// The cookie endpoint failed; a trace response alone still tells us the
	// node reached OpenAI's edge, but not whether the account region is allowed.
	if region, ok := traceRegion(f, "https://chat.openai.com/cdn-cgi/trace"); ok && region != "" {
		return Result{Tag: "GPT-" + region, Checked: true}
	}
	return Result{}
}

func checkNetflix(f Fetcher) Result {
	if region, status, ok := netflixFast(f); ok {
		switch status {
		case 403:
			return Result{Checked: true}
		case 200:
			if region != "" {
				return Result{Tag: "NF-" + region, Checked: true}
			}
		}
	}
	// title 81280792 is region-locked content; 70143836 is a Netflix Original.
	nonOriginal, nonOK := getStatus(f, "https://www.netflix.com/title/81280792")
	original, origOK := getStatus(f, "https://www.netflix.com/title/70143836")
	checked := nonOK || origOK
	switch {
	case nonOriginal == 403 || original == 403:
		return Result{Checked: checked}
	case nonOriginal == 200 || nonOriginal == 301:
		return Result{Tag: "NF", Checked: checked}
	case nonOriginal == 404 && (original == 200 || original == 301):
		return Result{Tag: "NF", Checked: checked}
	}
	return Result{Checked: checked}
}

func netflixFast(f Fetcher) (region string, status int, ok bool) {
	res, err := f("https://api.fast.com/netflix/speedtest/v2?https=true&token=YXNkZmFzZGxmbnNkYWZoYXNkZmhrYWxm&urlCount=1", browserUA)
	if err != nil {
		return "", 0, false
	}
	if res.StatusCode != 200 {
		return "", res.StatusCode, true
	}
	var data struct {
		Targets []struct {
			Location struct {
				Country string `json:"country"`
			} `json:"location"`
		} `json:"targets"`
	}
	if err := json.Unmarshal(res.Body, &data); err != nil || len(data.Targets) == 0 {
		return "", 200, true
	}
	return strings.ToUpper(strings.TrimSpace(data.Targets[0].Location.Country)), 200, true
}

var disneyRegionRe = regexp.MustCompile(`"region"\s*:\s*"([A-Za-z]{2})"`)

func checkDisney(f Fetcher) Result {
	res, err := f("https://www.disneyplus.com/", browserUA)
	if err != nil {
		return Result{}
	}
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return Result{Checked: true}
	}
	if bytes.Contains(bytes.ToLower(res.Body), []byte("not available in your region")) {
		return Result{Checked: true}
	}
	match := disneyRegionRe.FindSubmatch(res.Body)
	if len(match) < 2 {
		return Result{Checked: true}
	}
	return Result{Tag: "D+-" + strings.ToUpper(string(match[1])), Checked: true}
}

var youtubeRegionRes = []*regexp.Regexp{
	regexp.MustCompile(`"INNERTUBE_CONTEXT_GL"\s*:\s*"([A-Za-z]{2})"`),
	regexp.MustCompile(`"GL"\s*:\s*"([A-Za-z]{2})"`),
	regexp.MustCompile(`"countryCode"\s*:\s*"([A-Za-z]{2})"`),
}

func checkYouTube(f Fetcher) Result {
	res, err := f("https://www.youtube.com/premium?hl=en", browserUA)
	if err != nil {
		return Result{}
	}
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return Result{Checked: true}
	}
	bodyLower := bytes.ToLower(res.Body)
	if bytes.Contains(bodyLower, []byte("premium is not available in your country")) ||
		bytes.Contains(bodyLower, []byte("premium is not available in your region")) {
		return Result{Checked: true}
	}
	if !(bytes.Contains(bodyLower, []byte("youtube premium")) ||
		bytes.Contains(bodyLower, []byte("ad-free")) ||
		bytes.Contains(bodyLower, []byte(`"browseid":"spunlimited"`))) {
		return Result{Checked: true}
	}
	for _, re := range youtubeRegionRes {
		if match := re.FindSubmatch(res.Body); len(match) > 1 {
			return Result{Tag: "YT-" + strings.ToUpper(string(match[1])), Checked: true}
		}
	}
	return Result{Tag: "YT", Checked: true}
}

// claudeBlockedRegions is the set of countries Claude documents as unsupported.
var claudeBlockedRegions = map[string]bool{
	"AF": true, "BY": true, "CN": true, "CU": true, "HK": true,
	"IR": true, "KP": true, "MO": true, "RU": true, "SY": true,
}

func checkClaude(f Fetcher) Result {
	region, ok := traceRegion(f, "https://claude.ai/cdn-cgi/trace")
	if !ok {
		return Result{}
	}
	if region == "" || claudeBlockedRegions[region] {
		return Result{Checked: true}
	}
	return Result{Tag: "CL-" + region, Checked: true}
}

var tiktokRegionRe = regexp.MustCompile(`"region"\s*:\s*"([a-zA-Z-]+)"`)

func checkTikTok(f Fetcher) Result {
	res, err := f("https://www.tiktok.com/", browserUA)
	if err != nil {
		return Result{}
	}
	if res.StatusCode == 403 || res.StatusCode == 451 ||
		res.StatusCode < 200 || res.StatusCode >= 300 {
		return Result{Checked: true}
	}
	bodyLower := bytes.ToLower(res.Body)
	if bytes.Contains(bodyLower, []byte("access denied")) ||
		bytes.Contains(bodyLower, []byte("not available in your region")) ||
		bytes.Contains(bodyLower, []byte("tiktok is not available")) {
		return Result{Checked: true}
	}
	if match := tiktokRegionRe.FindSubmatch(res.Body); len(match) > 1 {
		region := strings.ToUpper(strings.SplitN(string(match[1]), "-", 2)[0])
		if region != "" {
			return Result{Tag: "TK-" + region, Checked: true}
		}
	}
	return Result{Checked: true}
}

func checkSpotify(f Fetcher) Result {
	res, err := f("https://www.spotify.com/api/content/v1/country-selector?platform=web&format=json", browserUA)
	if err != nil {
		return Result{}
	}
	if res.StatusCode == 403 || res.StatusCode == 451 ||
		res.StatusCode < 200 || res.StatusCode >= 300 {
		return Result{Checked: true}
	}
	bodyLower := bytes.ToLower(res.Body)
	if bytes.Contains(bodyLower, []byte("not available in your country")) {
		return Result{Checked: true}
	}
	marker := []byte(`"countryCode":"`)
	if index := bytes.Index(res.Body, marker); index >= 0 {
		rest := res.Body[index+len(marker):]
		if end := bytes.IndexByte(rest, '"'); end > 0 {
			code := strings.ToUpper(string(rest[:end]))
			if len(code) == 2 {
				return Result{Tag: "SP-" + code, Checked: true}
			}
		}
	}
	return Result{Checked: true}
}
