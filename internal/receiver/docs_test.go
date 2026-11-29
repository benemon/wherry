package receiver

import (
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"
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
			reason := match[1]
			switch reason {
			case "not started by task_started_by (<RFC 3339 time>)":
				reason = rejectionReasonStartBound
			case "not ended by task_ended_by (<RFC 3339 time>)":
				reason = rejectionReasonEndBound
			case "git remote host <host> is not in pool <pool>'s vcs hosts":
				reason = rejectionReasonVCS
			case "pool <pool> has no storage for S3 inputs":
				reason = rejectionReasonStorage
			}
			documented = append(documented, reason)
		}
	}
	slices.Sort(documented)
	want := slices.Sorted(slices.Values(rejectionLabels))
	if !slices.Equal(documented, want) {
		t.Fatalf("documented rejection texts %v; code %v", documented, want)
	}
}
