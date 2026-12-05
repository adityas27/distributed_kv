package e2e

import "encoding/json"

func jsonUnmarshal(b []byte, out any) error { return json.Unmarshal(b, out) }
