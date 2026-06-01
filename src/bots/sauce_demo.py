"""Bot async com Playwright."""
from playwright.async_api import async_playwright


async def executar(payload: dict) -> list[str]:
    user = payload.get("user", "standard_user")
    password = payload.get("password", "secret_sauce")

    async with async_playwright() as p:
        browser = await p.chromium.launch(headless=True, args=["--disable-blink-features=AutomationControlled"])
        try:
            ctx = await browser.new_context(locale="pt-BR", viewport={"width": 1366, "height": 768})
            page = await ctx.new_page()
            await page.goto("https://www.saucedemo.com/", wait_until="domcontentloaded")
            await page.locator("#user-name").fill(user)
            await page.locator("#password").fill(password)
            await page.locator("#login-button").click()
            await page.wait_for_url("**/inventory.html", timeout=10_000)
            titulos = await page.locator(".inventory_item_name").all_inner_texts()
            return titulos
        finally:
            await browser.close()
