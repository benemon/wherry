package main

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// Every docs link the CLI prints is a heading of wherry's docs with its explicit {#anchor}, under the published site.
func TestDocLinksAreDocsHeadings(t *testing.T) {
	heading := regexp.MustCompile(`(?m)^#{1,6} .* \{#([a-z0-9-]+)\}$`)
	for _, link := range []docLink{credentialSources} {
		page, err := os.ReadFile(filepath.Join("..", "..", "docs", link.page+".md"))
		if err != nil {
			t.Fatalf("%s: %v", docURL(link), err)
		}
		found := false
		for _, match := range heading.FindAllStringSubmatch(string(page), -1) {
			found = found || match[1] == link.anchor
		}
		if !found {
			t.Errorf("docs/%s.md has no heading {#%s} for %s", link.page, link.anchor, docURL(link))
		}
		if url := docURL(link); !strings.HasPrefix(url, docsSite) || strings.Contains(strings.TrimPrefix(url, docsSite), "/") {
			t.Errorf("%s is not a page of %s", url, docsSite)
		}
	}
}
