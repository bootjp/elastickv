package clusterbootstrap

import (
	internalutil "github.com/bootjp/elastickv/internal"
	"github.com/bootjp/elastickv/internal/nodeauth"
	"github.com/cockroachdb/errors"
)

func ValidateBootstrapStartupToken(token string, serviceTokenFiles []string) error {
	if token == "" {
		return errors.New("protected runtime requires a dedicated startup token")
	}
	return validateBootstrapServiceTokenSeparation(token, "startup token", serviceTokenFiles)
}

func validateBootstrapServiceTokenSeparation(token, name string, serviceTokenFiles []string) error {
	for _, path := range serviceTokenFiles {
		if path == "" {
			continue
		}
		other, err := internalutil.LoadBearerTokenFile(path, nodeauth.AdminTokenMaxBytes, "existing service token")
		if err != nil {
			return errors.Wrapf(err, "verify %s separation", name)
		}
		if other == token {
			return errors.Errorf("%s must differ from Admin, migration and S3 peer tokens", name)
		}
	}
	return nil
}
