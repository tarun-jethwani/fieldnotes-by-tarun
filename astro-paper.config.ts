import { defineAstroPaperConfig } from "./src/types/config";

export default defineAstroPaperConfig({
  site: {
    url: "https://astro-paper.pages.dev/",
    title: "FieldNotes by Tarun",
    description:
      "Field notes on Agentic AI, cloud and system design: the trade-offs, the costs, and what broke along the way.",
    author: "Tarun Jethwani",
    profile: "https://www.linkedin.com/in/tarunjethwani",
    ogImage: "default-og.jpg",
    lang: "en",
    timezone: "Asia/Kolkata",
    dir: "ltr",
  },
  posts: {
    perPage: 4,
    perIndex: 4,
  },
  features: {
    lightAndDarkMode: true,
    dynamicOgImage: true,
    showArchives: true,
    showBackButton: true,
    editPost: {
      enabled: false,
    },
    search: "pagefind",
    toc: true,
  },
  socials: [
    { name: "linkedin", url: "https://www.linkedin.com/in/tarunjethwani", linkTitle: "Tarun Jethwani on LinkedIn" },
    { name: "github",   url: "https://github.com/tarun-jethwani/",        linkTitle: "Tarun Jethwani on GitHub" },
    { name: "mail",     url: "mailto:Tarun.Jethwani@outlook.com",         linkTitle: "Email Tarun Jethwani" },
  ],
  shareLinks: [
    { name: "whatsapp", url: "https://wa.me/?text=" },
    { name: "facebook", url: "https://www.facebook.com/sharer.php?u=" },
    { name: "x",        url: "https://x.com/intent/post?url=" },
    { name: "telegram", url: "https://t.me/share/url?url=" },
    { name: "pinterest", url: "https://pinterest.com/pin/create/button/?url=" },
    { name: "mail",     url: "mailto:?subject=See%20this%20post&body=" },
  ],
});