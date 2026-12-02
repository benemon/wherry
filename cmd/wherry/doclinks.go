package main

// docsSite is where wherry's docs are published; every URL the CLI prints is one of its pages.
const docsSite = "https://benemon.github.io/wherry/"

// docLink is a section of wherry's docs: the page, docs/<page>.md, and the explicit {#anchor} of its heading.
type docLink struct {
	page, anchor string
}

// credentialSources is install-host's section on credential sources, which links each catalog agent's own
// authentication docs.
var credentialSources = docLink{"install-host", "credential-sources"}

func docURL(link docLink) string {
	return docsSite + link.page + "#" + link.anchor
}
