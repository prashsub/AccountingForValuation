// Run with Node and local Playwright against an authorized offline watchlist.
const assert = require("node:assert/strict")
const fs = require("node:fs")
const {pathToFileURL} = require("node:url")
const {chromium} = require("playwright")

async function test(browser, width, file) {
    const p = await browser.newPage({viewport:{width,height:900},offline:true})
    const errors = []
    p.on("pageerror", e => errors.push(e.message))
    await p.goto(pathToFileURL(file).href)
    const report = JSON.parse(fs.readFileSync(file.replace(/\.html$/, ".json"), "utf8"))
    assert.deepEqual(JSON.parse(await p.locator("#data").textContent()), report)
    if ("raw" in report.total) {
        const panel = p.locator("#panel")
        assert(await p.evaluate(() => document.documentElement.scrollWidth <= innerWidth))
        for (const [index, row] of report.rows.entries()) {
            const button = p.locator('.ticker[data-index="'+index+'"]')
            await button.focus()
            await p.keyboard.press("Enter")
            assert.deepEqual(errors, [])
            assert(await panel.isVisible())
            const text = await panel.innerText()
            for (const r of row.dates) {
                assert(text.includes(r.cutoff))
                if (r.pricing) assert(text.includes("Tier "+r.pricing.tier))
                if (r.award_reserve) assert(text.includes("Can cash cover replacement?"))
                if (r.price_gap) assert(text.includes(r.price_gap))
                if (r.participating) assert(text.includes(r.participating.basis))
                if (r.activity) assert(text.includes(r.activity.sensitivity.basis))
                if (r.share_review) assert(text.includes(r.share_review.method.replaceAll("-", " ")))
                if (r.market) {
                    const mid = r.market.rows[1]
                    if (mid.duration) assert(text.includes("How long must growth last?"))
                    if (mid.funding) assert(text.includes("Can earnings fund the growth?"))
                    if (r.history) {
                        assert(r.reading)
                        assert(text.includes(r.reading["Business evidence"]))
                    }
                    if (mid.growth != null) assert(text.includes((100*mid.growth).toFixed(2)+"%"))
                }
                for (const alt of r.alternatives || []) assert(text.includes(alt.assumption))
            }
            const trace = panel.locator("summary").filter({hasText:"anchor ·"}).first()
            if (row.dates[1].anchors) {
                await trace.click()
                assert((await panel.innerText()).includes("Context, units and source references"))
                await panel.locator("details[open] summary").filter({hasText:"Context, units"}).first().click()
                assert((await panel.innerText()).includes('"accession"'))
            }
            assert(await panel.evaluate(el => el.scrollWidth <= el.clientWidth))
            await p.keyboard.press("Escape")
            assert(!await panel.isVisible())
        }
        console.log(width, "all original rows and evidence passed")
    }
    const actual = report.rows.find(x => x.dates.every(r => r.status==="earnings only"))
    if (actual) {
        for (const row of [actual,...report.rows.filter(x=>x!==actual)]) {
            await p.locator('.ticker[data-index="'+report.rows.indexOf(row)+'"]').click()
            assert.deepEqual(errors,[])
            const panel = p.locator("#panel")
            assert(await panel.isVisible())
            if(row===actual) {
                const text = await panel.innerText()
                for(const r of row.dates) {
                    assert(text.includes(r.warnings.at(-1)))
                    assert(text.includes(r.forecast.method))
                }
                assert(text.includes("Anchor withheld"))
            }
            await p.keyboard.press("Escape")
        }
        console.log(width, "actual earnings-only report passed")
        await p.close()
        return 0
    }
    const [withheld, full, partial, failed] = [
        r => r.forecast && r.view && r.anchors && !r.market,
        r => r.market,
        r => r.annual && !r.anchors,
        r => r.annual && !r.anchors,
    ].map((query,i) => report.rows.filter(x => x.dates.every(query))[i===3?1:0])
    assert(withheld && full && partial && failed)
    // Remove only the unsupported layer of a real report. Never write the modified data.
    await p.evaluate(([a,b]) => {
        for (const r of data.rows[a].dates) {
            delete r.anchors
            r.status = "withheld"
            r.warnings = ["Persistence evidence unavailable"]
        }
        data.rows[a].change = {amounts:{}}
        for (const r of data.rows[b].dates) {
            delete r.view
            r.status = "error"
            r.warnings = ["File unavailable"]
        }
        draw()
    }, [report.rows.indexOf(withheld),report.rows.indexOf(failed)])
    const dialog = p.locator("#panel")
    for (const row of [withheld,full,failed,...report.rows.filter(x=>x!==failed && x.dates[1].annual)]) {
        await p.locator('.ticker[data-index="'+report.rows.indexOf(row)+'"]').click()
        if (errors.length) break
        assert(await dialog.isVisible())
        const text = await dialog.textContent()
        assert(report.dates.every(d => text.includes(d)))
        if (row===withheld) {
            assert(text.includes("Persistence evidence unavailable"))
            assert(text.includes("Anchor withheld"))
            assert(text.includes("Forward owner earnings"))
            for (const r of row.dates) assert(text.includes(r.forecast.method))
            assert(!text.includes("Repriced"))
        }
        if (row===failed) assert(text.includes("File unavailable"))
        if (row===full) assert(text.includes("Repriced"))
        assert(await dialog.evaluate(el => el.scrollWidth <= el.clientWidth))
        await p.keyboard.press("Escape")
    }
    console.log(width, errors.length ? errors : "passed")
    await p.close()
    return errors.length
}
;(async()=>{
    const browser = await chromium.launch({channel:"chrome",headless:true})
    try {
        for (const w of [375,1344]) if (await test(browser,w,process.argv[2])) process.exitCode=1
    } finally { await browser.close() }
})()
