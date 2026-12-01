import { existsSync } from 'node:fs'
import { defineConfig } from 'vitepress'

const sidebar = [
  {
    "text": "Get started",
    "items": [
      {
        "text": "Introduction",
        "link": "/introduction"
      },
      {
        "text": "Use cases",
        "link": "/use-cases"
      },
      {
        "text": "Install the wherry CLI",
        "link": "/install-cli"
      },
      {
        "text": "Quickstart (development)",
        "link": "/quickstart-development"
      }
    ]
  },
  {
    "text": "Deploy",
    "items": [
      {
        "text": "Install",
        "items": [
          {
            "text": "Overview",
            "link": "/install"
          },
          {
            "text": "Set up the operator",
            "link": "/install-operator"
          },
          {
            "text": "Receiver on Nomad",
            "link": "/install-receiver-nomad"
          },
          {
            "text": "Receiver on Kubernetes and OpenShift",
            "link": "/install-receiver-kubernetes"
          },
          {
            "text": "Receiver on systemd",
            "link": "/install-receiver-systemd"
          },
          {
            "text": "Set up a host",
            "link": "/install-host"
          },
          {
            "text": "Run a first task",
            "link": "/install-first-task"
          }
        ]
      },
      {
        "text": "Upgrade and uninstall",
        "link": "/upgrade"
      }
    ]
  },
  {
    "text": "Docs",
    "items": [
      {
        "text": "Key concepts",
        "link": "/concepts"
      },
      {
        "text": "Design",
        "link": "/design"
      },
      {
        "text": "Governance and security",
        "items": [
          {
            "text": "Governance",
            "link": "/governance"
          },
          {
            "text": "Security",
            "link": "/security"
          }
        ]
      },
      {
        "text": "Configuration",
        "items": [
          {
            "text": "Operator",
            "link": "/configuration-operator"
          },
          {
            "text": "Receiver",
            "link": "/configuration-receiver"
          },
          {
            "text": "Host",
            "link": "/configuration-host"
          },
          {
            "text": "Variables read implicitly",
            "link": "/credential-variables"
          },
          {
            "text": "Development instance",
            "link": "/configuration-development"
          }
        ]
      },
      {
        "text": "Operations",
        "items": [
          {
            "text": "Operator",
            "link": "/operations-operator"
          },
          {
            "text": "Operator view",
            "link": "/operator-view"
          },
          {
            "text": "Receivers",
            "link": "/operations-receivers"
          },
          {
            "text": "Hosts",
            "link": "/operations-hosts"
          },
          {
            "text": "Runbooks",
            "link": "/runbooks"
          }
        ]
      },
      {
        "text": "Plugins",
        "link": "/plugins"
      }
    ]
  },
  {
    "text": "Reference",
    "items": [
      {
        "text": "Commands",
        "link": "/commands"
      },
      {
        "text": "Development commands",
        "link": "/commands-dev"
      },
      {
        "text": "MCP tools",
        "link": "/mcp"
      },
      {
        "text": "Metrics",
        "link": "/metrics"
      },
      {
        "text": "Tracing",
        "link": "/tracing"
      },
      {
        "text": "Plugin protocol",
        "link": "/plugin-protocol"
      },
      {
        "text": "The wherry A2A extension",
        "link": "/a2a-extension-v1"
      }
    ]
  }
]

const check = (items) => {
  for (const item of items) {
    if (item.items) check(item.items)
    else if (!existsSync(new URL(`../../docs${item.link}.md`, import.meta.url))) {
      throw new Error(`Sidebar page does not exist: ${item.link}`)
    }
  }
}
check(sidebar)

// The pages are the repository's docs/, copied to src/ by the build, so they also read as plain Markdown on GitHub;
// rendered from outside this directory, their imports would not resolve against node_modules. The build also copies
// wherry-plugins' examples/ to src/examples/ for the Plugins page's snippet imports, and each plugin's README.md to
// src/plugins/<plugin>/README.md for the Install pages' includes of its install region; they are not pages.
export default defineConfig({
  title: 'wherry',
  description: 'An execution fabric for delegated agent work.',
  base: '/wherry/',
  srcDir: 'src',
  srcExclude: ['examples/**', 'plugins/**'],
  ignoreDeadLinks: false,
  vite: { publicDir: '../../brand' },
  head: [
    // The base path prefixes head links; VitePress does not add it here.
    ['link', { rel: 'icon', type: 'image/svg+xml', href: '/wherry/favicon/favicon.svg' }],
    ['link', { rel: 'preconnect', href: 'https://fonts.googleapis.com' }],
    ['link', { rel: 'stylesheet', href: 'https://fonts.googleapis.com/css2?family=Outfit:wght@400;500;600&family=IBM+Plex+Mono:wght@400;500&display=swap' }],
    ['meta', { name: 'theme-color', content: '#00290B' }],
  ],
  themeConfig: {
    logo: { light: '/svg/wherry-horizontal.svg', dark: '/svg/wherry-horizontal-cream.svg' },
    // The lockup carries the wordmark.
    siteTitle: false,
    nav: [
      { text: 'Install', link: '/install' },
      { text: 'Configuration', link: '/configuration-host' },
      { text: 'Commands', link: '/commands' },
      { text: 'GitHub', link: 'https://github.com/benemon/wherry' },
    ],
    sidebar,
    outline: { level: [2, 3] },
  },
})
