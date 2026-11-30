package receiver

import (
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/benemon/wherry/internal/wire"
)

func TestA2AErrorsNameEveryRejection(t *testing.T) {
	doc, err := os.ReadFile("../../docs/a2a-extension-v1.md")
	if err != nil {
		t.Fatal(err)
	}
	_, section, ok := strings.Cut(string(doc), "\n### Errors\n")
	if !ok {
		t.Fatal("a2a-extension-v1.md has no Errors section")
	}
	section, _, _ = strings.Cut(section, "\n## ")
	backticked := regexp.MustCompile("`([^`]+)`")
	var documented []string
	for _, line := range strings.Split(section, "\n") {
		cells := strings.Split(line, "|")
		if len(cells) < 5 || strings.TrimSpace(cells[2]) != "rejected" {
			continue
		}
		for _, match := range backticked.FindAllStringSubmatch(cells[3], -1) {
			documented = append(documented, match[1])
		}
	}
	slices.Sort(documented)
	// The rejections whose status text is not their label, each text from the code that writes it.
	statusTexts := map[string]string{
		rejectionReasonRunID:      wire.CheckRunID(wire.SubmissionBinding{}).Error(),
		rejectionReasonStartBound: strings.Replace(wire.NotStartedBy(0), wire.RFC3339(0), "<time>", 1),
		rejectionReasonEndBound:   strings.Replace(wire.NotEndedBy(0), wire.RFC3339(0), "<time>", 1),
		rejectionReasonVCS:        vcsHostRejection("<host>", "<pool>"),
		rejectionReasonStorage:    storageRejection("<pool>"),
	}
	var want []string
	for _, label := range rejectionLabels {
		if text, ok := statusTexts[label]; ok {
			label = text
		}
		want = append(want, label)
	}
	slices.Sort(want)
	if !slices.Equal(documented, want) {
		t.Fatalf("documented rejection texts %v; code %v", documented, want)
	}
}
