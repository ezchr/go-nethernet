package nethernet

import (
	"crypto/rand"
	"fmt"

	"github.com/pion/webrtc/v4"
)

// The vanilla client's WebRTC stack (libwebrtc) generates its local ICE credentials as a 4-character username
// fragment and a 24-character password, both from the base64 alphabet (ICE_UFRAG_LENGTH / ICE_PWD_LENGTH). pion
// generates 16 and 32 letters-only characters. The difference is visible in every offer and answer.
const (
	iceUsernameFragmentLength = 4
	icePasswordLength         = 24
	iceCredentialAlphabet     = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"
)

// randomICECredential returns n characters of the base64 alphabet from crypto/rand.
func randomICECredential(n int) (string, error) {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	for i := range b {
		b[i] = iceCredentialAlphabet[int(b[i])&63]
	}
	return string(b), nil
}

// connAPI returns the [webrtc.API] for one connection. With a SettingEngine, it is a new API from a copy of that
// SettingEngine carrying fresh credentials in the vanilla client's format (pion only takes local ICE credentials
// from the SettingEngine, so they cannot be set per connection on a shared API). Without one, it is the given API.
func connAPI(settings *webrtc.SettingEngine, api *webrtc.API) (*webrtc.API, error) {
	if settings == nil {
		return api, nil
	}
	ufrag, err := randomICECredential(iceUsernameFragmentLength)
	if err != nil {
		return nil, fmt.Errorf("generate ICE username fragment: %w", err)
	}
	pwd, err := randomICECredential(icePasswordLength)
	if err != nil {
		return nil, fmt.Errorf("generate ICE password: %w", err)
	}
	se := *settings
	se.SetICECredentials(ufrag, pwd)
	return webrtc.NewAPI(webrtc.WithSettingEngine(se)), nil
}
