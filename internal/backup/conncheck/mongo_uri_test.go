package conncheck

import (
	"errors"
	"strings"
	"testing"
)

func TestValidateMongoURI(t *testing.T) {
	for _, ok := range []string{
		"mongodb://u:p@db1:27017,db2:27018/?replicaSet=rs0&authSource=admin&tls=true",
		"mongodb://db1/",
		"mongodb://db1",
		"mongodb+srv://u:p@cluster.example.com/app?retryWrites=true",
		"mongodb://u:p@db1/?authMechanism=SCRAM-SHA-256",
		"mongodb://u:p@db1/?authmechanism=scram-sha-1",
		"mongodb://u:p%3Fx%26authMechanism%3DMONGODB-AWS@db1/", // escaped in the password: not an option
	} {
		if err := ValidateMongoURI(ok); err != nil {
			t.Errorf("ValidateMongoURI(%q) = %v, want nil", ok, err)
		}
	}
	for _, bad := range []string{
		"mongodb://attacker:27017/?authMechanism=MONGODB-OIDC&authMechanismProperties=ENVIRONMENT:k8s",
		"mongodb://attacker/?AUTHMECHANISM=mongodb-oidc",
		"mongodb://attacker/?authMechanism=MONGODB-OIDC&authMechanismProperties=ENVIRONMENT:azure,TOKEN_RESOURCE:x",
		"mongodb://attacker/?authMechanism=MONGODB-AWS",
		"mongodb://attacker/?authMechanism=MONGODB-X509&tlsCertificateKeyFile=/etc/strand/client.pem",
		"mongodb://attacker/?authMechanism=GSSAPI",
		"mongodb://attacker/?authMechanism=PLAIN",
		"mongodb://attacker/?authMechanismProperties=SERVICE_NAME:x",
		"mongodb://attacker/?AuthMechanismProperties=ENVIRONMENT:k8s",
		"mongodb://attacker/?auth%4Dechanism=MONGODB-AWS",
		"mongodb://attacker/?tls=true;authMechanism=MONGODB-AWS",
		"mongodb://attacker/?tlsCAFile=/etc/shadow",
		"mongodb://attacker/?TLSCertificateKeyFile=/root/key.pem",
		"mongodb://attacker/?sslClientCertificateKeyFile=/root/key.pem",
		"mongodb://attacker/?sslcertificateauthorityfile=/root/ca.pem",
		"mongodb://attacker/?tlsPrivateKeyFile=/root/key.pem",
		"mongodb://attacker/?proxyHost=evil&proxyPort=1080",
		"mongodb://attacker/?ProxyUsername=x",
		"mongodb+srv://u:secretpw@attacker.example/?authMechanism=MONGODB-OIDC",
	} {
		err := ValidateMongoURI(bad)
		if err == nil {
			t.Errorf("ValidateMongoURI(%q) = nil, want refusal", bad)
			continue
		}
		if !errors.Is(err, ErrMongoURIOption) {
			t.Errorf("ValidateMongoURI(%q) = %v, want ErrMongoURIOption", bad, err)
		}
		if strings.Contains(err.Error(), "secretpw") || strings.Contains(err.Error(), "attacker") {
			t.Errorf("error leaks the URI: %v", err)
		}
	}
	if err := ValidateMongoURI("http://x/"); err == nil {
		t.Error("non-mongodb scheme accepted")
	}
}
