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
