package discover_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/api-go/discover"
)

func TestRequestIDLengthAndExistingID(t *testing.T) {
	const legacy = "O5ESRMmK8cXOT4qM7HMrRLNiWbjVYYA6"
	for _, incoming := range []string{"", legacy} {
		request := httptest.NewRequest(http.MethodGet, "http://entry/", nil)
		request.Header.Set(discover.HeaderRequestId, incoming)
		discover.PrepareRequest(request)
		found := request.Header.Get(discover.HeaderRequestId)
		if incoming == "" && len(found) != 12 {
			t.Fatalf("generated Request ID length = %d, want 12", len(found))
		}
		if incoming != "" && found != incoming {
			t.Fatal("existing Request ID changed")
		}
	}
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		if len(request.Header.Get(discover.HeaderRequestId)) != 12 {
			t.Error("outgoing call did not receive a 12-character Request ID")
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer upstream.Close()
	app := "request-id-length-test"
	addr := strings.TrimPrefix(upstream.URL, "http://")
	discover.AddExternalApp(app, "1")
	discover.SetNode(app, addr, 100)
	defer discover.SetNode(app, addr, 0)
	if result := discover.NewCaller(nil, nil).Get(app, "/"); result.Error != nil {
		t.Fatal(result.Error)
	}
}
