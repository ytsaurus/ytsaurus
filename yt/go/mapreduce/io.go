package mapreduce

import (
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"

	"golang.org/x/xerrors"

	"go.ytsaurus.tech/yt/go/yson"
)

type jobContext struct {
	vault     map[string]string
	jobCookie int

	in         *os.File
	out        []*os.File
	statistics io.Writer
}

func (c *jobContext) LookupVault(name string) (value string, ok bool) {
	value, ok = c.vault[name]
	return
}

func (c *jobContext) JobCookie() int {
	return c.jobCookie
}

func (c *jobContext) initEnv() error {
	c.vault = map[string]string{}

	vaultValue := os.Getenv("YT_SECURE_VAULT")
	if vaultValue != "" {
		// Secure vault values are not necessarily strings; e.g. docker_auth is a map.
		// String values are decoded, any other value is kept as its YSON text.
		var rawVault map[string]yson.RawValue
		if err := yson.Unmarshal([]byte(vaultValue), &rawVault); err != nil {
			return xerrors.Errorf("corrupted secure vault: %w", err)
		}

		for name, raw := range rawVault {
			var value string
			err := yson.Unmarshal(raw, &value)
			var typeErr *yson.TypeError
			switch {
			case err == nil:
				c.vault[name] = value
			case errors.As(err, &typeErr):
				c.vault[name] = string(raw)
			default:
				return xerrors.Errorf("corrupted secure vault: %w", err)
			}
		}
	}

	jobCookie := os.Getenv("YT_JOB_COOKIE")
	if jobCookie != "" {
		if cookie, err := strconv.Atoi(jobCookie); err != nil {
			return xerrors.Errorf("corrupted job cookie: %w", err)
		} else {
			c.jobCookie = cookie
		}
	}

	return nil
}

func (c *jobContext) onError(err error) {
	_, _ = fmt.Fprintf(os.Stderr, "error: %+v\n", err)
	os.Exit(1)
}
