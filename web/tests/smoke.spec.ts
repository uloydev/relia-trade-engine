import { expect, test, type Page } from "@playwright/test";

const EMAIL = process.env.RELIA_DEMO_EMAIL ?? "trader@relia.local";
const PASSWORD = process.env.RELIA_DEMO_PASSWORD ?? "relia-demo-pass";

async function signIn(page: Page) {
  await page.goto("/");
  await page.getByLabel("Login").fill(EMAIL);
  await page.getByLabel("Password").fill(PASSWORD);
  await page.getByRole("button", { name: "Sign in" }).click();
  await expect(page.getByRole("heading", { name: "Order ticket" })).toBeVisible();
  await expect(page.locator(".account-summary")).toBeVisible();
}

test("login, market order, close dialog cancel and confirm", async ({ page }) => {
  await signIn(page);
  await expect(page.getByText("No open positions.")).toBeVisible();

  await page.getByLabel("Quantity").fill("1.00");
  await expect(page.getByRole("button", { name: "Buy 1.00 EURUSD" })).toBeEnabled();
  await page.getByRole("button", { name: "Buy 1.00 EURUSD" }).click();
  await expect(page.locator(".ticket-message")).toHaveText(/^Order filled: 1\.00 EURUSD at 1\.\d+\.$/);
  await expect(page.getByRole("button", { name: "Close EURUSD position" })).toBeVisible();

  // Cancel path changes nothing.
  await page.getByRole("button", { name: "Close EURUSD position" }).click();
  const dialog = page.getByRole("dialog", { name: "Close EURUSD?" });
  await expect(dialog).toBeVisible();
  await expect(dialog.getByText("Market close of 1.00 lots. Realized P/L is set at fill.")).toBeVisible();
  await dialog.getByRole("button", { name: "Cancel" }).click();
  await expect(dialog).toBeHidden();
  await expect(page.getByRole("button", { name: "Close EURUSD position" })).toBeVisible();

  // Confirm closes and records the deal.
  await page.getByRole("button", { name: "Close EURUSD position" }).click();
  const confirm = page.getByRole("dialog", { name: "Close EURUSD?" });
  await confirm.getByRole("button", { name: "Close position" }).click();
  await expect(page.locator(".live-region")).toHaveText(/^Position closed\. Realized P\/L /);
  await expect(page.getByText("No open positions.")).toBeVisible();
  await expect(page.getByRole("cell", { name: /Filled/ }).first()).toBeVisible();
  await expect(page.getByLabel("Login")).toHaveCount(0);
});

test("reject with NO_MONEY keeps the form and shows the code", async ({ page }) => {
  await signIn(page);
  await page.getByLabel("Quantity").fill("100.00");
  const submit = page.getByRole("button", { name: "Buy 100.00 EURUSD" });
  await expect(submit).toBeEnabled();
  await submit.click();
  await expect(page.getByText(/Not enough free margin|NO_MONEY/)).toBeVisible();
  await expect(page.getByText("NO_MONEY")).toContainText("NO_MONEY");
  await expect(page.getByLabel("Quantity")).toHaveValue("100.00");
  await expect(page.getByRole("status").filter({ hasText: "Trading paused" })).toHaveCount(0);

  // Client-side range validation keeps submit disabled and preserves input.
  await page.getByLabel("Quantity").fill("0.00");
  await expect(page.getByText("Enter a quantity between 0.01 and 100.00.")).toBeVisible();
  await expect(page.getByRole("button", { name: "Buy EURUSD" })).toBeDisabled();
});

test("stale quotes show the banner, dash values and pause trading", async ({ page }) => {
  await page.route("**/v1/quotes*", async (route) => {
    const response = await route.fetch();
    const quotes = (await response.json()) as Array<Record<string, unknown>>;
    const nowMicros = Date.now() * 1000;
    for (const quote of quotes) {
      quote.stale = true;
      quote.last_update_micros = nowMicros - 5_000_000;
    }
    await route.fulfill({ response, json: quotes });
  });
  await signIn(page);
  await expect(page.getByText(/Quotes are \d+s old\. Trading is paused\./)).toBeVisible();
  await expect(page.locator(".quote-number").first()).toHaveText("--");
  await expect(page.getByRole("button", { name: /Buy 1\.00 EURUSD/ })).toBeDisabled();
  await expect(page.getByText("Trading paused while quotes are stale.")).toBeVisible();
});

test("theme toggle persists across reload", async ({ page }) => {
  await signIn(page);
  await expect(page.locator("html")).toHaveAttribute("data-theme", "light");
  await page.getByRole("button", { name: "Dark" }).click();
  await expect(page.locator("html")).toHaveAttribute("data-theme", "dark");
  const stored = await page.evaluate(() => localStorage.getItem("relia.theme"));
  expect(stored).toBe("dark");
  await page.reload();
  await expect(page.locator("html")).toHaveAttribute("data-theme", "dark");
  await expect(page.getByRole("heading", { name: "Order ticket" })).toBeVisible();
});

test("invalid login shows AUTH_INVALID", async ({ page }) => {
  await page.goto("/");
  await page.getByLabel("Login").fill(EMAIL);
  await page.getByLabel("Password").fill("wrong-password");
  await page.getByRole("button", { name: "Sign in" }).click();
  await expect(page.getByText("Login or password is incorrect. Code AUTH_INVALID.")).toBeVisible();
  await expect(page.getByRole("heading", { name: "Sign in" })).toBeVisible();
});

test("mobile 390: tabs, no overflow, 44 px targets, place and close", async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await signIn(page);
  await expect(page.getByRole("navigation", { name: "Trading panels" })).toBeVisible();
  const overflow = await page.evaluate(
    () => document.documentElement.scrollWidth - window.innerWidth,
  );
  expect(overflow).toBeLessThanOrEqual(0);

  await page.getByRole("button", { name: "Quotes", exact: true }).click();
  await expect(page.getByRole("table", { name: "Watchlist" })).toBeVisible();
  await page.getByRole("button", { name: "Orders", exact: true }).click();
  await expect(page.getByRole("heading", { name: "Orders" })).toBeVisible();
  await page.getByRole("button", { name: "Trade", exact: true }).click();
  await page.getByLabel("Quantity").fill("0.10");
  await page.getByRole("button", { name: "Buy 0.10 EURUSD" }).click();
  await expect(page.locator(".ticket-message")).toHaveText(/^Order filled: 0\.10 EURUSD at /);

  await page.getByRole("button", { name: "Positions", exact: true }).click();
  await expect(page.getByRole("button", { name: "Close EURUSD position" })).toBeVisible();
  const sizes = await page.evaluate(() => {
    const buttons = Array.from(document.querySelectorAll("button")).filter((el) => el.offsetParent !== null);
    return buttons.map((el) => el.getBoundingClientRect().height);
  });
  for (const size of sizes) expect(size).toBeGreaterThanOrEqual(43.5);

  await page.getByRole("button", { name: "Close EURUSD position" }).click();
  const dialog = page.getByRole("dialog", { name: "Close EURUSD?" });
  await dialog.getByRole("button", { name: "Close position" }).click();
  await expect(page.locator(".live-region")).toHaveText(/^Position closed\. Realized P\/L /);
  await expect(page.getByText("No open positions.")).toBeVisible();
  const mobileOverflow = await page.evaluate(
    () => document.documentElement.scrollWidth - window.innerWidth,
  );
  expect(mobileOverflow).toBeLessThanOrEqual(0);
});

test("disconnected banner appears and polling reconnects without reload", async ({ page }) => {
  await signIn(page);
  await page.route("**/v1/**", (route) => route.abort());
  await expect(page.getByRole("status").filter({ hasText: "Connection lost. Reconnecting." })).toBeVisible();
  await page.unroute("**/v1/**");
  await expect(page.getByText("Connected")).toBeVisible();
  await expect(page.getByRole("status").filter({ hasText: "Connection lost. Reconnecting." })).toHaveCount(0);
});

test("768 and 1024 layouts have no horizontal overflow", async ({ page }) => {
  for (const width of [768, 1024]) {
    await page.setViewportSize({ width, height: 900 });
    await page.goto("/");
    if (await page.getByRole("heading", { name: "Sign in" }).isVisible()) {
      await page.getByLabel("Login").fill(EMAIL);
      await page.getByLabel("Password").fill(PASSWORD);
      await page.getByRole("button", { name: "Sign in" }).click();
    }
    await expect(page.getByRole("heading", { name: "Order ticket" })).toBeVisible();
    const overflow = await page.evaluate(
      () => document.documentElement.scrollWidth - window.innerWidth,
    );
    expect(overflow).toBeLessThanOrEqual(0);
    await page.evaluate(() => sessionStorage.clear());
  }
});

test("challenge summary renders from API in light, dark, and mobile", async ({ page }) => {
  await signIn(page);
  const session = await page.evaluate(() => ({
    token: sessionStorage.getItem("relia.token"),
    accountId: sessionStorage.getItem("relia.accountId"),
  }));
  expect(session.token).toBeTruthy();
  expect(session.accountId).toBeTruthy();
  const start = await page.request.post(
    `http://127.0.0.1:8080/v1/accounts/${session.accountId}/challenges`,
    {
      headers: {
        Authorization: `Bearer ${session.token}`,
        "Idempotency-Key": `pw-challenge-${Date.now()}`,
      },
      data: {
        rules: {
          profit_target: "100000.00",
          max_daily_loss: "100000.00",
          max_total_drawdown: "100000.00",
          min_trading_days: 1,
        },
      },
    },
  );
  expect(start.ok()).toBeTruthy();

  const panel = page.locator(".challenge-panel");
  await expect(page.getByRole("heading", { name: "Challenge" })).toBeVisible();
  await expect(panel).toContainText("Phase 1");
  await expect(panel).toContainText("Active");
  await expect(panel).toContainText("100,000.00");
  await expect(panel).toContainText("Profit progress");

  await page.getByRole("button", { name: "Dark" }).click();
  await expect(page.locator("html")).toHaveAttribute("data-theme", "dark");
  await expect(panel).toBeVisible();
  const darkBackground = await panel.evaluate((element) => getComputedStyle(element).backgroundColor);
  await page.getByRole("button", { name: "Light" }).click();
  await expect(page.locator("html")).toHaveAttribute("data-theme", "light");
  const lightBackground = await panel.evaluate((element) => getComputedStyle(element).backgroundColor);
  expect(lightBackground).not.toBe(darkBackground);

  await page.setViewportSize({ width: 390, height: 844 });
  await expect(panel).toBeVisible();
  const overflow = await page.evaluate(
    () => document.documentElement.scrollWidth - window.innerWidth,
  );
  expect(overflow).toBeLessThanOrEqual(0);
});
