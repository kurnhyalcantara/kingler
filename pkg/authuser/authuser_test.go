package authuser

import (
	"errors"
	"testing"
)

func TestParse(t *testing.T) {
	raw := `{"identity_id":"identity_1", "aud":["corporate-portal"],"aal":"AAL2","roles":[],"future":"x"}`
	user, err := Parse([]string{raw})
	if err != nil {
		t.Fatal(err)
	}
	if user.IdentityID != "identity_1" || user.Aud[0] != "corporate-portal" || user.AAL != "AAL2" {
		t.Errorf("user = %+v", user)
	}
	if user.Raw() != raw {
		t.Errorf("Raw() = %q, want the original JSON unchanged", user.Raw())
	}
}

func TestParseRejects(t *testing.T) {
	valid := `{"identity_id":"identity_1"}`
	tests := map[string][]string{
		"missing":           nil,
		"repeated":          {valid, valid},
		"joined by a proxy": {valid + "," + valid},
		"not JSON":          {"identity_1"},
		"null":              {"null"},
		"empty identity_id": {`{"identity_id":""}`},
		"wrong field type":  {`{"identity_id":"identity_1","roles":"admin"}`},
	}
	for name, values := range tests {
		t.Run(name, func(t *testing.T) {
			user, err := Parse(values)
			if !errors.Is(err, ErrInvalid) {
				t.Errorf("err = %v, want ErrInvalid", err)
			}
			if user.IdentityID != "" {
				t.Errorf("user = %+v, want zero value on error", user)
			}
		})
	}
}
