package clusterbootstrap

import (
	internalutil "github.com/bootjp/elastickv/internal"
	"github.com/bootjp/elastickv/internal/nodeauth"
	"github.com/cockroachdb/errors"
)

func ValidateBootstrapStartupToken(token string, serviceTokenFiles []string) error {
	return validateBootstrapTokens(token, "", serviceTokenFiles)
}

func validateBootstrapTokens(startup, controller string, serviceTokenFiles []string) error {
	if startup == "" {
		return errors.New("protected runtime requires a dedicated startup token")
	}
	if controller == startup {
		return errors.New("learner controller token must differ from the startup token")
	}
	for _, path := range serviceTokenFiles {
		if path == "" {
			continue
		}
		other, err := internalutil.LoadBearerTokenFile(path, nodeauth.AdminTokenMaxBytes, "existing service token")
		if err != nil {
			return errors.Wrap(err, "verify protected token separation")
		}
		switch other {
		case startup:
			return errors.New("startup token must differ from Admin, migration and S3 peer tokens")
		case controller:
			return errors.New("learner controller token must differ from Admin, migration and S3 peer tokens")
		}
	}
	return nil
}
