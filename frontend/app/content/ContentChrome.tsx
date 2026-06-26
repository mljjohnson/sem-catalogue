"use client";

// Route-scoped blue chrome for the /content subtree.
//
// The global header / nav / help button are styled orange for the rest of the
// app. While the user is anywhere under /content we recolour them to match the
// blue-anchored catalogue design system. This component carries no UI of its
// own — it just toggles a `cx-blue-chrome` class on <body> (CSS in
// src/header.css keys off it) and swaps the header logo to the blue variant.
// On unmount (navigating away) it restores the original orange chrome.

import { useEffect } from "react";

export default function ContentChrome() {
  useEffect(() => {
    const body = document.body;
    body.classList.add("cx-blue-chrome");

    const logo = document.querySelector<HTMLImageElement>(".header-logo");
    const original = logo?.getAttribute("src") ?? null;
    if (logo) logo.setAttribute("src", "/catalogue/mi-logo-blue.svg");

    return () => {
      body.classList.remove("cx-blue-chrome");
      if (logo && original) logo.setAttribute("src", original);
    };
  }, []);

  return null;
}
