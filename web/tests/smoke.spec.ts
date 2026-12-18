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

test("lost placement reply retries the committed order without a second fill", async ({ page }) => {
  await signIn(page);
  const receipts: Array<{ key: string | undefined; orderId: number; dealId: number }> = [];
  await page.route("**/v1/orders", async (route) => {
    const response = await route.fetch({ maxRetries: 0 });
    expect(response.status()).toBe(200);
    const { order } = await response.json();
    expect(order.state).toBe("filled");
    receipts.push({ key: route.request().headers()["idempotency-key"], orderId: order.order_id, dealId: order.deal_id });
    if (receipts.length === 1) await route.abort("connectionreset");
    else await route.fulfill({ response });
  });
  await page.getByLabel("Quantity").fill("0.01");
  const buy = page.getByRole("button", { name: "Buy 0.01 EURUSD" });
  await buy.click();
  await expect(page.locator(".ticket-message")).toHaveText("Connection lost. Reconnecting.");
  await expect(buy).toBeEnabled();
  await buy.click();
  await expect(page.locator(".ticket-message")).toContainText("Order filled: 0.01 EURUSD");
  expect(receipts).toHaveLength(2);
  expect(receipts[0].key).toBeTruthy();
  expect(receipts[0].dealId).toBeGreaterThan(0);
  expect(receipts[1]).toEqual(receipts[0]);
  await page.getByRole("button", { name: "Close EURUSD position" }).click();
  const dialog = page.getByRole("dialog", { name: "Close EURUSD?" });
  await expect(dialog).toContainText("Market close of 0.01 lots.");
  await dialog.getByRole("button", { name: "Close position" }).click();
  await expect(page.getByText("No open positions.")).toBeVisible();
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

test("pending limit order, modify and cancel dialogs, keyboard, light and dark", async ({ page }) => {
  await signIn(page);
  const typeGroup = page.getByRole("group", { name: "Order type" });
  await typeGroup.getByRole("button", { name: "Limit", exact: true }).click();
  await page.getByLabel("Limit price").fill("1.08000");
  await expect(
    page.locator(".ticket-stats > div").filter({ hasText: "Reference price" }).locator("dd"),
  ).toHaveText("1.08000");
  await expect(
    page.locator(".ticket-stats > div").filter({ hasText: "Estimated margin" }).locator("dd"),
  ).toContainText("108,000.00 USD");
  await page.getByRole("button", { name: "Buy 1.00 EURUSD" }).click();
  await expect(page.locator(".ticket-message")).toHaveText(/^Order pending: 1\.00 EURUSD Limit\.$/);

  const row = page.getByRole("row", { name: /Limit 1\.08000.*Pending/ });
  await expect(row).toBeVisible();
  await expect(row.getByText("GTC")).toBeVisible();

  await page.getByRole("button", { name: "Dark" }).click();
  await expect(page.locator("html")).toHaveAttribute("data-theme", "dark");
  await expect(row).toBeVisible();
  await page.getByRole("button", { name: "Light" }).click();
  await expect(page.locator("html")).toHaveAttribute("data-theme", "light");

  const modifyBtn = row.getByRole("button", { name: /Modify EURUSD order/ });
  await modifyBtn.click();
  const modifyDialog = page.getByRole("dialog", { name: "Modify EURUSD order" });
  await expect(modifyDialog).toBeVisible();
  await expect(modifyDialog.getByLabel("Quantity")).toBeFocused();
  await page.keyboard.press("Escape");
  await expect(modifyDialog).toBeHidden();
  await expect(modifyBtn).toBeFocused();

  await modifyBtn.click();
  const dialog = page.getByRole("dialog", { name: "Modify EURUSD order" });
  await dialog.getByLabel("Quantity").fill("2.00");
  await dialog.getByRole("button", { name: "Save changes" }).click();
  await expect(page.locator(".live-region")).toHaveText(/^Order modified: 2\.00 EURUSD at 1\.08000\.$/);
  await expect(dialog).toBeHidden();
  const updatedRow = page.getByRole("row", { name: /2\.00.*Limit 1\.08000.*Pending/ });
  await expect(updatedRow).toBeVisible();

  const cancelBtn = updatedRow.getByRole("button", { name: /Cancel EURUSD order/ });
  await cancelBtn.click();
  const cancelDialog = page.getByRole("dialog", { name: "Cancel EURUSD order?" });
  await expect(cancelDialog).toBeVisible();
  await expect(cancelDialog.getByText(/This removes it from the order book\./)).toBeVisible();
  await expect(cancelDialog.getByRole("button", { name: "Keep order" })).toBeFocused();
  await page.keyboard.press("Escape");
  await expect(cancelDialog).toBeHidden();
  await expect(cancelBtn).toBeFocused();

  await cancelBtn.click();
  const confirm = page.getByRole("dialog", { name: "Cancel EURUSD order?" });
  await confirm.getByRole("button", { name: "Cancel order" }).click();
  await expect(page.locator(".live-region")).toHaveText(/^Order cancelled: pending EURUSD order \d+\.$/);
  await expect(page.getByRole("dialog", { name: "Cancel EURUSD order?" })).toBeHidden();
  await expect(page.getByRole("row", { name: /2\.00.*Limit 1\.08000.*Cancelled/ })).toBeVisible();
});

test("stop-limit GTD ticket fields and validation errors", async ({ page }) => {
  await signIn(page);
  const typeGroup = page.getByRole("group", { name: "Order type" });
  const tifGroup = page.getByRole("group", { name: "Time in force" });

  await typeGroup.getByRole("button", { name: "Limit", exact: true }).click();
  await page.getByLabel("Limit price").fill("");
  await expect(page.getByText("Enter a limit price.")).toBeVisible();
  await expect(page.getByRole("button", { name: "Buy 1.00 EURUSD" })).toBeDisabled();
  await page.getByLabel("Limit price").fill("1.095005");
  await expect(page.getByText("Enter a valid limit price.")).toBeVisible();
  await expect(page.getByRole("button", { name: "Buy 1.00 EURUSD" })).toBeDisabled();

  await typeGroup.getByRole("button", { name: "Stop", exact: true }).click();
  await expect(page.getByLabel("Limit price")).toBeDisabled();
  await expect(page.getByLabel("Stop price")).toBeEnabled();
  await page.getByLabel("Stop price").fill("1.10000");
  await expect(page.getByRole("button", { name: "Buy 1.00 EURUSD" })).toBeEnabled();

  await typeGroup.getByRole("button", { name: "Stop limit", exact: true }).click();
  await page.getByLabel("Limit price").fill("1.09500");
  await page.getByLabel("Stop price").fill("1.10000");
  await expect(page.getByLabel("GTD expiry")).toBeDisabled();
  await tifGroup.getByRole("button", { name: "GTD", exact: true }).click();
  await expect(page.getByLabel("GTD expiry")).toBeEnabled();
  await expect(page.getByText("Enter a GTD expiry.")).toBeVisible();
  await expect(page.getByRole("button", { name: "Buy 1.00 EURUSD" })).toBeDisabled();
  await page.getByLabel("GTD expiry").fill("2000-01-01T00:00");
  await expect(page.getByText("Expiry must be in the future.")).toBeVisible();
  await page.getByLabel("GTD expiry").fill("2099-12-31T23:59");
  await expect(page.getByRole("button", { name: "Buy 1.00 EURUSD" })).toBeEnabled();
  await page.getByRole("button", { name: "Buy 1.00 EURUSD" }).click();
  await expect(page.locator(".ticket-message")).toHaveText(/^Order pending: 1\.00 EURUSD Stop limit\.$/);
  const row = page.getByRole("row", { name: /Stop limit.*Stop 1\.10000 Limit 1\.09500.*GTD/ });
  await expect(row).toBeVisible();
  await expect(row.getByText("Pending")).toBeVisible();
  await expect(row.getByText("Triggered")).toHaveCount(0);
  await tifGroup.getByRole("button", { name: "GTC", exact: true }).click();
  await expect(page.getByLabel("GTD expiry")).toBeDisabled();
});

test("modify shows server ORDER_FROZEN error and keeps the dialog", async ({ page }) => {
  await signIn(page);
  const typeGroup = page.getByRole("group", { name: "Order type" });
  await typeGroup.getByRole("button", { name: "Limit", exact: true }).click();
  await page.getByLabel("Limit price").fill("1.06000");
  await page.getByRole("button", { name: "Buy 1.00 EURUSD" }).click();
  await expect(page.locator(".ticket-message")).toHaveText(/^Order pending: 1\.00 EURUSD Limit\.$/);

  await page.route("**/v1/orders/*", async (route) => {
    if (route.request().method() === "PATCH") {
      await route.fulfill({
        status: 409,
        contentType: "application/json",
        body: JSON.stringify({
          code: "ORDER_FROZEN",
          message: "Order is within the freeze level and cannot be changed.",
          request_id: "req-frozen",
          retryable: false,
        }),
      });
    } else {
      await route.continue();
    }
  });
  const row = page.getByRole("row", { name: /Limit 1\.06000.*Pending/ });
  await row.getByRole("button", { name: /Modify EURUSD order/ }).click();
  const dialog = page.getByRole("dialog", { name: "Modify EURUSD order" });
  await dialog.getByLabel("Quantity").fill("3.00");
  await dialog.getByRole("button", { name: "Save changes" }).click();
  await expect(dialog.getByText(/ORDER_FROZEN/)).toBeVisible();
  await expect(dialog).toBeVisible();
  await expect(dialog.getByRole("button", { name: "Save changes" })).toBeEnabled();
  await page.keyboard.press("Escape");
  await expect(dialog).toBeHidden();
  await page.unroute("**/v1/orders/*");

  await row.getByRole("button", { name: /Cancel EURUSD order/ }).click();
  const confirm = page.getByRole("dialog", { name: "Cancel EURUSD order?" });
  await confirm.getByRole("button", { name: "Cancel order" }).click();
  await expect(page.locator(".live-region")).toHaveText(/^Order cancelled: pending EURUSD order \d+\.$/);
});

test("mobile 390 pending order modify and cancel with no overflow", async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await signIn(page);
  const typeGroup = page.getByRole("group", { name: "Order type" });
  await typeGroup.getByRole("button", { name: "Limit", exact: true }).click();
  await page.getByLabel("Limit price").fill("1.07000");
  await page.getByRole("button", { name: "Buy 1.00 EURUSD" }).click();
  await expect(page.locator(".ticket-message")).toHaveText(/^Order pending: 1\.00 EURUSD Limit\.$/);

  await page.getByRole("button", { name: "Orders", exact: true }).click();
  await expect(page.getByRole("heading", { name: "Orders" })).toBeVisible();
  const row = page.getByRole("row", { name: /Limit 1\.07000.*Pending/ });
  await expect(row).toBeVisible();
  const modifyBtn = row.getByRole("button", { name: /Modify EURUSD order/ });
  const cancelBtn = row.getByRole("button", { name: /Cancel EURUSD order/ });
  await expect(modifyBtn).toBeVisible();
  await expect(cancelBtn).toBeVisible();
  for (const button of [modifyBtn, cancelBtn]) {
    const box = await button.boundingBox();
    expect(box?.height ?? 0).toBeGreaterThanOrEqual(43.5);
  }
  expect(
    await page.evaluate(() => document.documentElement.scrollWidth - window.innerWidth),
  ).toBeLessThanOrEqual(0);

  await modifyBtn.click();
  const dialog = page.getByRole("dialog", { name: "Modify EURUSD order" });
  await expect(dialog).toBeVisible();
  await expect(dialog.getByLabel("Quantity")).toBeFocused();
  await dialog.getByLabel("Quantity").fill("2.00");
  await dialog.getByRole("button", { name: "Save changes" }).click();
  await expect(page.locator(".live-region")).toHaveText(/^Order modified: 2\.00 EURUSD at 1\.07000\.$/);
  await expect(dialog).toBeHidden();
  const updatedRow = page.getByRole("row", { name: /2\.00.*Limit 1\.07000.*Pending/ });
  await expect(updatedRow).toBeVisible();
  expect(
    await page.evaluate(() => document.documentElement.scrollWidth - window.innerWidth),
  ).toBeLessThanOrEqual(0);

  await updatedRow.getByRole("button", { name: /Cancel EURUSD order/ }).click();
  const confirm = page.getByRole("dialog", { name: "Cancel EURUSD order?" });
  await expect(confirm).toBeVisible();
  expect(
    await page.evaluate(() => document.documentElement.scrollWidth - window.innerWidth),
  ).toBeLessThanOrEqual(0);
  await confirm.getByRole("button", { name: "Cancel order" }).click();
  await expect(page.locator(".live-region")).toHaveText(/^Order cancelled: pending EURUSD order \d+\.$/);
  await expect(page.getByRole("row", { name: /2\.00.*Limit 1\.07000.*Cancelled/ })).toBeVisible();
  expect(
    await page.evaluate(() => document.documentElement.scrollWidth - window.innerWidth),
  ).toBeLessThanOrEqual(0);
});

test("market order with SL and TP shows protection and OCO cancel", async ({ page }) => {
  await signIn(page);
  const slInput = page.getByLabel("Stop loss");
  const tpInput = page.getByLabel("Take profit");
  await slInput.fill("1.09000");
  await expect(page.getByText("Stop loss must be below reference price.")).toBeVisible();
  await expect(page.getByRole("button", { name: "Buy 1.00 EURUSD" })).toBeDisabled();
  await slInput.fill("1.08300");
  await tpInput.fill("1.08000");
  await expect(page.getByText("Take profit must be above reference price.")).toBeVisible();
  await expect(page.getByRole("button", { name: "Buy 1.00 EURUSD" })).toBeDisabled();
  await tpInput.fill("1.08600");
  await expect(page.getByRole("button", { name: "Buy 1.00 EURUSD" })).toBeEnabled();
  await page.getByRole("button", { name: "Buy 1.00 EURUSD" }).click();
  await expect(page.locator(".ticket-message")).toHaveText(/^Order filled: 1\.00 EURUSD at /);

  await expect(page.getByRole("button", { name: "Close EURUSD position" })).toBeVisible();
  const positionsPanel = page.locator(".area-positions");
  await expect(positionsPanel.getByRole("cell", { name: "1.08300" })).toBeVisible();
  await expect(positionsPanel.getByRole("cell", { name: "1.08600" })).toBeVisible();

  const slRow = page.getByRole("row", { name: /Stop loss.*Active/ });
  const tpRow = page.getByRole("row", { name: /Take profit.*Active/ });
  await expect(slRow).toBeVisible();
  await expect(tpRow).toBeVisible();
  const entryRow = page.getByRole("row", { name: /SL 1\.08300.*TP 1\.08600/ });
  await expect(entryRow).toBeVisible();

  // Cancel one protective; OCO cancels the other; position stays open without protection.
  await slRow.getByRole("button", { name: /Cancel EURUSD order/ }).click();
  const dialog = page.getByRole("dialog", { name: "Cancel EURUSD order?" });
  await expect(dialog).toBeVisible();
  await expect(dialog.getByText(/Cancel active/)).toBeVisible();
  await dialog.getByRole("button", { name: "Cancel order" }).click();
  await expect(page.locator(".live-region")).toHaveText(/^Order cancelled: active EURUSD order \d+\.$/);
  await expect(page.getByRole("row", { name: /Stop loss.*Active/ })).toHaveCount(0);
  await expect(page.getByRole("row", { name: /Take profit.*Active/ })).toHaveCount(0);
  await expect(page.getByRole("button", { name: "Close EURUSD position" })).toBeVisible();

  // Close the remaining position.
  await page.getByRole("button", { name: "Close EURUSD position" }).click();
  const closeDialog = page.getByRole("dialog", { name: "Close EURUSD?" });
  await closeDialog.getByRole("button", { name: "Close position" }).click();
  await expect(page.locator(".live-region")).toHaveText(/^Position closed\. Realized P\/L /);
});

test("modify pending order SL/TP fields and clear them", async ({ page }) => {
  await signIn(page);
  const typeGroup = page.getByRole("group", { name: "Order type" });
  await typeGroup.getByRole("button", { name: "Limit", exact: true }).click();
  await page.getByLabel("Limit price").fill("1.08000");
  await page.getByRole("button", { name: "Buy 1.00 EURUSD" }).click();
  await expect(page.locator(".ticket-message")).toHaveText(/^Order pending: 1\.00 EURUSD Limit\.$/);
  const row = page.getByRole("row", { name: /Limit 1\.08000.*Pending/ });
  await row.getByRole("button", { name: /Modify EURUSD order/ }).click();
  const dialog = page.getByRole("dialog", { name: "Modify EURUSD order" });
  await dialog.getByLabel("Stop loss").fill("1.07500");
  await dialog.getByLabel("Take profit").fill("1.09500");
  await dialog.getByRole("button", { name: "Save changes" }).click();
  await expect(dialog).toBeHidden();
  await expect(page.getByRole("row", { name: /SL 1\.07500.*TP 1\.09500.*Pending/ })).toBeVisible();

  await page.getByRole("row", { name: /SL 1\.07500.*TP 1\.09500.*Pending/ })
    .getByRole("button", { name: /Modify EURUSD order/ })
    .click();
  const dialog2 = page.getByRole("dialog", { name: "Modify EURUSD order" });
  await expect(dialog2.getByLabel("Stop loss")).toHaveValue("1.07500");
  await expect(dialog2.getByLabel("Take profit")).toHaveValue("1.09500");
  await dialog2.getByLabel("Stop loss").fill("1.09000");
  await expect(dialog2.getByText("Stop loss must be below reference price.")).toBeVisible();
  await expect(dialog2.getByRole("button", { name: "Save changes" })).toBeDisabled();
  await dialog2.getByLabel("Stop loss").fill("");
  await dialog2.getByLabel("Take profit").fill("");
  await dialog2.getByRole("button", { name: "Save changes" }).click();
  await expect(dialog2).toBeHidden();
  await expect(page.getByRole("row", { name: /Limit 1\.08000.*Pending/ })).toBeVisible();
  // Cleanup pending order.
  await page.getByRole("row", { name: /Limit 1\.08000.*Pending/ })
    .getByRole("button", { name: /Cancel EURUSD order/ })
    .click();
  await page.getByRole("dialog", { name: "Cancel EURUSD order?" })
    .getByRole("button", { name: "Cancel order" })
    .click();
  await expect(page.locator(".live-region")).toHaveText(/^Order cancelled: pending EURUSD order \d+\.$/);
});

test("partial close quantity dialog reduces position", async ({ page }) => {
  await signIn(page);
  await page.getByLabel("Quantity").fill("2.00");
  await page.getByRole("button", { name: "Buy 2.00 EURUSD" }).click();
  await expect(page.locator(".ticket-message")).toHaveText(/^Order filled: 2\.00 EURUSD at /);
  await page.getByRole("button", { name: "Close EURUSD position" }).click();
  const dialog = page.getByRole("dialog", { name: "Close EURUSD?" });
  await expect(dialog).toBeVisible();
  await expect(dialog.getByText("Market close of 2.00 lots. Realized P/L is set at fill.")).toBeVisible();
  const qtyInput = dialog.getByLabel("Quantity to close");
  await expect(qtyInput).toHaveValue("2.00");
  await qtyInput.fill("3.00");
  await expect(dialog.getByText("Quantity cannot exceed the position size.")).toBeVisible();
  await expect(dialog.getByRole("button", { name: "Close position" })).toBeDisabled();
  await qtyInput.fill("");
  await expect(dialog.getByText("Enter a quantity to close.")).toBeVisible();
  await qtyInput.fill("0.50");
  await expect(dialog.getByText("Market close of 0.50 lots. Realized P/L is set at fill.")).toBeVisible();
  await dialog.getByRole("button", { name: "Close position" }).click();
  await expect(page.locator(".live-region")).toHaveText(/^Position reduced\. Realized P\/L /);
  await expect(page.getByRole("row", { name: /EURUSD.*1\.50/ })).toBeVisible();
  // Close remainder.
  await page.getByRole("button", { name: "Close EURUSD position" }).click();
  const finalDialog = page.getByRole("dialog", { name: "Close EURUSD?" });
  await expect(finalDialog.getByLabel("Quantity to close")).toHaveValue("1.50");
  await finalDialog.getByRole("button", { name: "Close position" }).click();
  await expect(page.locator(".live-region")).toHaveText(/^Position closed\. Realized P\/L /);
});
