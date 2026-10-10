package cloud

import "fmt"

// GenerateRcloneConfig produces the [r2] remote for an rclone config file,
// carrying the given credentials.
func GenerateRcloneConfig(accountID, accessKeyID, secretAccessKey string) string {
	return fmt.Sprintf(`[r2]
type = s3
provider = Cloudflare
access_key_id = %s
secret_access_key = %s
endpoint = https://%s.r2.cloudflarestorage.com
`, accessKeyID, secretAccessKey, accountID)
}
