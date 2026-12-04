"use strict";

const menu = document.querySelector(".menu-toggle");
const navigation = document.querySelector("#navigation");
if (menu && navigation) {
    menu.hidden = false;
    navigation.dataset.collapsed = "true";
    menu.addEventListener("click", () => {
        const expanded = menu.getAttribute("aria-expanded") === "true";
        menu.setAttribute("aria-expanded", String(!expanded));
        navigation.dataset.collapsed = String(expanded);
    });
}

for (const form of document.querySelectorAll("form[data-auto-filter]")) {
    let timer;
    form.querySelector(".fallback")?.setAttribute("hidden", "");
    form.addEventListener("change", (event) => {
        if (event.target instanceof HTMLSelectElement) {
            clearTimeout(timer);
            form.requestSubmit();
        }
    });
    form.addEventListener("input", (event) => {
        if (event.target.matches("[data-debounce]") && !event.isComposing) {
            clearTimeout(timer);
            timer = setTimeout(() => form.requestSubmit(), 400);
        }
    });
    form.addEventListener("compositionend", (event) => {
        if (event.target.matches("[data-debounce]")) {
            clearTimeout(timer);
            timer = setTimeout(() => form.requestSubmit(), 400);
        }
    });
    form.addEventListener("submit", () => clearTimeout(timer));
}

// History may restore a changed form value even though the results belong to the URL.
window.addEventListener("pageshow", (event) => {
    const navigationType = performance.getEntriesByType("navigation")[0]?.type;
    if (!event.persisted && navigationType !== "back_forward") return;
    setTimeout(() => {
        for (const form of document.querySelectorAll("form[data-auto-filter]")) {
            form.reset();
            for (const option of form.querySelectorAll("option[hidden]")) {
                option.hidden = false;
            }
        }
    }, 0);
});

const appSearch = document.querySelector("[data-app-search]");
const appSelect = document.querySelector("#portal-app");
if (appSearch && appSelect) {
    appSearch.hidden = false;
    appSearch.addEventListener("input", () => {
        const query = appSearch.value.trim().toLowerCase();
        for (const option of appSelect.options) {
            option.hidden = !option.selected && !option.text.toLowerCase().includes(query);
        }
    });
    appSearch.addEventListener("keydown", (event) => {
        if (event.key === "Enter") {
            event.preventDefault();
            appSelect.focus();
        }
    });
}

for (const button of document.querySelectorAll("button[data-copy]")) {
    const source = document.getElementById(button.dataset.copy);
    if (!source || !navigator.clipboard) continue;
    button.hidden = false;
    button.addEventListener("click", async () => {
        try {
            await navigator.clipboard.writeText(source.value ?? source.textContent);
            button.textContent = "Copied";
        } catch {
            button.textContent = "Copy unavailable";
        }
    });
}
