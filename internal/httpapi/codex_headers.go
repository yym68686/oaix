package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"time"

	"github.com/yym68686/oaix/internal/tokens"
)

const (
	codexOriginator           = "codex_cli_rs"
	defaultCodexClientVersion = "0.180.0"
	codexAgentSuffix          = " (Debian 13.0.0; x86_64) WindowsTerminal"
	codexUserAgent            = codexOriginator + "/" + defaultCodexClientVersion + codexAgentSuffix
	codexReleaseURL           = "https://registry.npmjs.org/@openai%2fcodex/latest"
)

var stableCodexVersion = regexp.MustCompile(`^(0|[1-9][0-9]{0,8})\.(0|[1-9][0-9]{0,8})\.(0|[1-9][0-9]{0,8})$`)

func (a *App) catalogVersion() string {
	if a != nil && a.modelCatalog != nil {
		if v := a.modelCatalog.version.Load(); v != nil {
			return *v
		}
	}
	return defaultCodexClientVersion
}

// RunCatalogVersionUpdates checks only public package metadata. It never downloads
// a package, uses an account proxy or sends user credentials to the registry.
func (a *App) RunCatalogVersionUpdates(ctx context.Context) {
	client := &http.Client{
		Timeout:       8 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	for ctx.Err() == nil {
		delay := 6 * time.Hour
		if err := a.updateCatalogVersion(ctx, client, codexReleaseURL); err != nil {
			if ctx.Err() != nil {
				return
			}
			delay = 15 * time.Minute
			a.logger.Warn("Codex catalog version check failed", "version", a.catalogVersion(), "error", err)
		} else {
			a.logger.Info("Codex catalog version checked", "version", a.catalogVersion())
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
	}
}

func (a *App) updateCatalogVersion(ctx context.Context, client *http.Client, endpoint string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return err
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("registry status %d", resp.StatusCode)
	}
	var pkg struct{ Name, Version string }
	body, err := io.ReadAll(io.LimitReader(resp.Body, 256<<10))
	if err != nil {
		return err
	}
	if json.Unmarshal(body, &pkg) != nil || pkg.Name != "@openai/codex" || !stableCodexVersion.MatchString(pkg.Version) {
		return errors.New("invalid Codex package metadata")
	}
	if tokens.CompareClientVersions(pkg.Version, a.catalogVersion()) > 0 {
		a.modelCatalog.version.Store(&pkg.Version)
		a.tokens.RefreshModelCatalogsOnNextUse()
	}
	return nil
}
