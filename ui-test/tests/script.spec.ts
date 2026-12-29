// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

import {
    test,
    expect,
    takeScreenshot,
    withRole,
    withSiteAdmin,
} from '@/utils/fixtures'
import { expectNotification, expectPageHeader } from '@/utils/assertions'
import { withExpectedConsoleErrors } from '@/utils/expect-console-errors'
import { workflowAnalysisProductionSanitizedBase64 } from '@/fixtures/workflow_analysis_production_sanitized'
import type { Locator } from '@playwright/test'

type WorkflowAnalysisEvent = {
    sequence_id: number
    type:
        'FunctionCall' | 'FunctionReturn' | 'ActivityStart' | 'ActivityComplete'
    details: {
        error?: unknown
        position?: string
        functionName?: string
        functionCallSequenceID?: number
        activityStartSequenceID?: number
        result?: {
            DependencyScripts?: Record<string, { name: string }>
        }
    }
    timing?: {
        timestamp?: string
        failure_details?: {
            message: string
        }
    }
}

type WorkflowNavigationState = {
    eventIndex: string | undefined
    eventSequenceID: string | undefined
    requestedSequenceID: string | undefined
    sourceName: string | undefined
    timelineSequenceID: string | undefined
}

// The collapse button of a timeline row sits where the call started and handles
// its own clicks. A click on the middle of the row hits it in some runs, so click
// next to the row number, which the button never reaches.
async function clickTimelineRow(row: Locator) {
    await row.click({ position: { x: 48, y: 18 } })
}

async function loadProductionDerivedAnalysis() {
    const compressed = Uint8Array.from(
        atob(workflowAnalysisProductionSanitizedBase64),
        function decodeByte(character) {
            return character.charCodeAt(0)
        }
    )
    const decompressed = new Blob([compressed])
        .stream()
        .pipeThrough(new DecompressionStream('gzip'))
    return JSON.parse(await new Response(decompressed).text()) as {
        events: WorkflowAnalysisEvent[]
        script_name: string
    }
}

function sourceNameFromPosition(position?: string) {
    return position?.match(/^(.*):\d+:\d+$/)?.[1] || null
}

function buildExpectedSourceNames(
    events: WorkflowAnalysisEvent[],
    initialSourceName: string,
    availableSourceNames: Set<string>
) {
    const eventsBySequenceID = new Map(
        events.map(function indexEvent(event) {
            return [event.sequence_id, event]
        })
    )
    const expectedSourceNames: string[] = []
    let currentSourceName = initialSourceName
    let latestFunctionPosition: string | undefined

    for (const event of events) {
        if (event.type === 'FunctionCall' && event.details.position) {
            latestFunctionPosition = event.details.position
        }

        let position = event.details.position
        if (event.type === 'FunctionReturn') {
            position = eventsBySequenceID.get(
                event.details.functionCallSequenceID || -1
            )?.details.position
        }
        position ||= latestFunctionPosition

        const sourceName = sourceNameFromPosition(position)
        if (sourceName && availableSourceNames.has(sourceName)) {
            currentSourceName = sourceName
        }
        expectedSourceNames.push(currentSourceName)
    }

    return expectedSourceNames
}

function timelineSequenceID(event: WorkflowAnalysisEvent) {
    if (event.type === 'FunctionReturn') {
        return event.details.functionCallSequenceID
    }
    if (event.type === 'ActivityComplete') {
        return event.details.activityStartSequenceID
    }
    return event.sequence_id
}

test.describe('Script Explorer', () => {
    test('missing scripts redirect with a one-time notification', async ({
        page,
    }) => {
        for (const path of [
            '/script/missing-script.star',
            '/script/missing-script.star/00000000-0000-0000-0000-000000000001',
        ]) {
            await test.step(path, async () => {
                await page.goto(`${path}?tenant=default`)
                await expect
                    .soft(
                        page.getByRole('heading', {
                            name: 'Script not found in this tenant',
                        })
                    )
                    .toBeVisible()
                await expect
                    .soft(
                        page.getByText('Select a different script', {
                            exact: true,
                        })
                    )
                    .toBeVisible()
                await expect.soft(page).toHaveURL(/\/script\?tenant=default$/)
                await expect
                    .soft(
                        page.getByRole('heading', {
                            name: 'No Script Selected',
                        })
                    )
                    .toBeVisible()
                await page.reload()
                await expect
                    .soft(
                        page.getByRole('heading', {
                            name: 'No Script Selected',
                        })
                    )
                    .toBeVisible()
                await expect
                    .soft(
                        page.getByRole('heading', {
                            name: 'Script not found in this tenant',
                        })
                    )
                    .toHaveCount(0)
            })
        }
    })

    test('missing script versions fall back to the latest version', async ({
        page,
        testData,
    }) => {
        const scriptName = testData['SCRIPT_NAMES'].split(',')[0]
        await page.goto(
            `/script/${scriptName}/00000000-0000-0000-0000-000000000001?tenant=default`
        )
        const latestVersion = page.getByTestId('version-item').first()
        await expect.soft(latestVersion).toHaveAttribute('selected', '')
        await expect
            .soft(page.getByTestId('code-panel'))
            .toContainText('alpha_v3')
        const latestURL = await latestVersion
            .getByRole('link')
            .getAttribute('href')
        expect(
            latestURL,
            'Latest version link must have a destination'
        ).not.toBeNull()
        await expect.soft(page).toHaveURL(new URL(latestURL!, page.url()).href)
        expect
            .soft(new URL(page.url()).searchParams.get('tenant'))
            .toBe('default')
        await expect
            .soft(
                page.getByRole('heading', {
                    name: 'Script not found in this tenant',
                })
            )
            .toHaveCount(0)
        await page.reload()
        await expect
            .soft(page.getByTestId('code-panel'))
            .toContainText('alpha_v3')
        await expect.soft(latestVersion).toHaveAttribute('selected', '')
    })

    test('navigation and version switching', async ({ page, testData }) => {
        const SCRIPT_NAMES = testData['SCRIPT_NAMES'].split(',')
        expect(
            SCRIPT_NAMES.length,
            'SCRIPT_NAMES must be seeded'
        ).toBeGreaterThan(0)
        await test.step('page loads and shows scripts without a selected script', async () => {
            await page.goto('/script')
            await expectPageHeader(page)

            await expect(page.getByTestId('script-item')).toHaveCount(6)

            for (const name of SCRIPT_NAMES) {
                await expect
                    .soft(
                        page
                            .getByTestId('script-item')
                            .filter({ hasText: name })
                    )
                    .toBeVisible()
            }

            await expect(
                page.getByRole('heading', { name: 'No Script Selected' })
            ).toBeVisible()
        })

        await test.step('click a script and verify latest version loads with 3 versions shown', async () => {
            await page
                .getByTestId('script-item')
                .filter({ hasText: SCRIPT_NAMES[0] })
                .click()
            await expect(page).toHaveURL(
                new RegExp(`/script/${SCRIPT_NAMES[0]}`)
            )

            const versionItems = page.getByTestId('version-item')
            await expect(versionItems).toHaveCount(3)
            await expect(versionItems.first()).toHaveAttribute('selected', '')
            await expect(page.getByTestId('code-panel')).toContainText(
                'alpha_v3'
            )
            await expect(
                page.getByRole('heading', { name: 'No Script Selected' })
            ).not.toBeVisible()
        })

        let secondVersionUrl: string
        await test.step('click 2nd version and assert contents change', async () => {
            await page.getByTestId('version-item').nth(1).click()

            const codePanel = page.getByTestId('code-panel')
            await expect(codePanel).toContainText('alpha_v2')
            await expect(codePanel).not.toContainText('alpha_v3')

            secondVersionUrl = page.url()
        })

        await test.step('refresh page and assert same version is still shown', async () => {
            await page.reload()
            await expectPageHeader(page)

            await expect(page.getByTestId('code-panel')).toContainText(
                'alpha_v2'
            )
            expect(page.url()).toBe(secondVersionUrl)
        })
    })

    // race condition with `fetch` + `window.location.reload` in underlying `tag-editor`
    // we cannot reliably wait for underlying behavior, so just skip test for now since this component really shouldn't be doing this
    test.fixme('tagging', async ({ page, testData }) => {
        const SCRIPT_NAMES = testData['SCRIPT_NAMES'].split(',')
        const tagEditor = page.locator('tag-editor')

        await test.step('navigate directly to a script', async () => {
            await page.goto(`/script/${SCRIPT_NAMES[1]}`)
            await expectPageHeader(page)
            await expect(page.getByTestId('code-panel')).toContainText(
                'beta_v3'
            )
        })

        await test.step('add tag1 via Enter key', async () => {
            await page.getByRole('button', { name: 'Edit tags' }).click()

            const tagInput = page.getByPlaceholder('Add tag and press Enter...')
            await expect(tagInput).toBeVisible()
            await tagInput.fill('tag1')
            await tagInput.press('Enter')

            await tagEditor.getByRole('button', { name: 'Save Tags' }).click()
            await page.waitForURL(`**/script/${SCRIPT_NAMES[1]}`)
            await expectPageHeader(page)
        })

        await test.step('add tag2 via Save Tags button', async () => {
            await page.getByRole('button', { name: 'Edit tags' }).click()

            await page
                .getByPlaceholder('Add tag and press Enter...')
                .fill('tag2')

            await tagEditor.getByRole('button', { name: 'Save Tags' }).click()
            await page.waitForURL(`**/script/${SCRIPT_NAMES[1]}`)
            await expectPageHeader(page)

            const tagDisplay = page.getByTestId('tag-display')
            await expect.soft(tagDisplay.getByText('tag1')).toBeVisible()
            await expect.soft(tagDisplay.getByText('tag2')).toBeVisible()
        })

        await test.step('add tag-to-cancel and cancel, then verify it was not added', async () => {
            await page.getByRole('button', { name: 'Edit tags' }).click()

            const tagInput = page.getByPlaceholder('Add tag and press Enter...')
            await tagInput.fill('tag-to-cancel')
            await tagInput.press('Enter')

            await expect(tagEditor.getByText('tag-to-cancel')).toBeVisible()

            await tagEditor
                .getByRole('button', { name: 'Cancel', exact: true })
                .click()

            await page.getByRole('button', { name: 'Edit tags' }).click()
            await expect(tagEditor.getByTestId('tag-badge')).toHaveCount(2)
            await tagEditor
                .getByRole('button', { name: 'Cancel', exact: true })
                .click()

            await page.reload()
            await expectPageHeader(page)

            const tagDisplay = page.getByTestId('tag-display')
            await expect.soft(tagDisplay.getByText('tag1')).toBeVisible()
            await expect.soft(tagDisplay.getByText('tag2')).toBeVisible()
            await expect(page.getByText('tag-to-cancel')).toHaveCount(0)
        })

        await test.step('delete all tags via Save Tags', async () => {
            await page.getByRole('button', { name: 'Edit tags' }).click()

            while ((await tagEditor.getByTestId('remove-tag').count()) > 0) {
                await tagEditor.getByTestId('remove-tag').first().click()
            }

            await tagEditor.getByRole('button', { name: 'Save Tags' }).click()
            await page.waitForURL(`**/script/${SCRIPT_NAMES[1]}`)
            await expectPageHeader(page)

            await expect(
                page.getByTestId('tag-display').getByText('No tags')
            ).toBeVisible()
        })
    })

    test('ctrl+f opens monaco find and matches regex', async ({
        page,
        testData,
    }) => {
        const SCRIPT_NAMES = testData['SCRIPT_NAMES'].split(',')
        await page.goto(`/script/${SCRIPT_NAMES[0]}`)
        await expectPageHeader(page)
        await expect(page.getByTestId('code-panel')).toContainText('alpha_v3')

        const modifier = process.platform === 'darwin' ? 'Meta' : 'Control'
        await page.keyboard.press(`${modifier}+f`)

        const editor = page.locator('nve-monaco-editor')
        const findInput = editor
            .locator('.find-widget')
            .getByRole('textbox')
            .first()
        await expect(findInput).toBeVisible()

        // Enable regex mode
        const regexToggle = editor
            .locator('.find-widget')
            .getByRole('checkbox', { name: /regular expression/i })
        if (!(await regexToggle.isChecked())) {
            await regexToggle.click()
        }

        await findInput.fill('alpha_v\\d+')
        // Monaco shows "1 of N" (or similar) in the match count when there are results
        await expect(
            editor.locator('.find-widget').locator('.matchesCount')
        ).toHaveText(/\d+ of \d+/)
    })

    test('screenshot test', async ({ page }, testInfo) => {
        await page.goto('/script')
        await expect(
            page.getByRole('heading', { name: 'No Script Selected' })
        ).toBeVisible()
        await takeScreenshot(page, testInfo)
    })

    test('screenshot test script detail', async ({
        page,
        testData,
    }, testInfo) => {
        const SCRIPT_NAMES = testData['SCRIPT_NAMES'].split(',')
        await page.goto(`/script/${SCRIPT_NAMES[0]}`)
        await expectPageHeader(page)
        await expect(page.getByTestId('code-panel')).toContainText('alpha_v3')
        await takeScreenshot(page, testInfo)
    })

    test('screenshot test script version editor', async ({
        page,
        testData,
    }, testInfo) => {
        const SCRIPT_NAMES = testData['SCRIPT_NAMES'].split(',')
        await page.goto(`/script/${SCRIPT_NAMES[0]}`)
        await expectPageHeader(page)
        // Wait for version list to appear, then click the 2nd version
        const versionItems = page.getByTestId('version-item')
        await expect(versionItems).toHaveCount(3)
        await versionItems.nth(1).click()
        // Wait for code panel to update to the selected version
        await expect(page.getByTestId('code-panel')).toContainText('alpha_v2')
        await takeScreenshot(page, testInfo)
    })

    test('screenshot test timeline view', async ({
        page,
        testData,
    }, testInfo) => {
        const workflowId = testData['SCRIPT_WORKFLOW_ID']
        expect(
            workflowId,
            'SCRIPT_WORKFLOW_ID must be seeded by test setup'
        ).toBeTruthy()
        await page.goto(`/script/timeline?workflow_id=${workflowId}`)
        await expectPageHeader(page)
        await expect(page.getByTestId('analysis-layout')).toHaveAttribute(
            'data-layout-mode',
            'timeline'
        )
        await expect(page.getByTestId('analysis-timeline')).toBeVisible()
        await expect(page.getByTestId('analysis-debugger')).toBeHidden()
        await expect(page.getByTestId('analysis-debugger')).toHaveAttribute(
            'hidden',
            ''
        )
        await takeScreenshot(page, testInfo)
    })

    for (const siteAdmin of [false, true]) {
        test(`workflow debug navigation for ${siteAdmin ? 'site admin' : 'viewer'}`, async ({
            page,
            testData,
        }) => {
            if (siteAdmin) {
                await withSiteAdmin(page)
            } else {
                await withRole(page, 'viewer')
            }
            const workflowId = testData['SCRIPT_ANALYSIS_WORKFLOW_ID']
            const runId = testData['SCRIPT_ANALYSIS_RUN_ID']
            expect(workflowId).toBeTruthy()
            expect(runId).toBeTruthy()
            const params = new URLSearchParams({
                workflow_id: workflowId,
                run_id: runId,
            })
            await page.goto(`/script/debug?${params}`)
            await expect(
                page.getByRole('heading', { name: 'Workflow Analysis' })
            ).toBeVisible()
            await expect(page.getByTestId('analysis-layout')).toHaveAttribute(
                'data-layout-mode',
                'debugger'
            )

            const actions = page.locator('temporal-button')
            const timeline = actions.locator(
                '[data-tooltip-content="Timeline"]'
            )
            await expect(timeline).toBeVisible()
            await expect(
                actions.locator('[data-tooltip-content="Open in Temporal"]')
            ).toHaveCount(siteAdmin ? 1 : 0)

            const popupPromise = page.waitForEvent('popup')
            await timeline.click()
            const timelinePage = await popupPromise
            await expect(timelinePage).toHaveURL(
                /\/script\/analysis\?view=timeline/
            )
            const destination = new URL(timelinePage.url())
            expect(destination.searchParams.get('workflow_id')).toBe(workflowId)
            expect(destination.searchParams.get('run_id')).toBe(runId)
            await expect
                .soft(
                    timelinePage.getByRole('heading', {
                        name: 'Timeline',
                        exact: true,
                    })
                )
                .toBeVisible()
            await expect(
                timelinePage.getByTestId('analysis-layout')
            ).toHaveAttribute('data-layout-mode', 'timeline')
            await timelinePage.close()
        })
    }

    test('screenshot test debug view', async ({ page, testData }, testInfo) => {
        const workflowId = testData['SCRIPT_WORKFLOW_ID']
        expect(
            workflowId,
            'SCRIPT_WORKFLOW_ID must be seeded by test setup'
        ).toBeTruthy()
        await page.goto(`/script/debug?workflow_id=${workflowId}`)
        await expectPageHeader(page)
        await expect(page.getByTestId('analysis-layout')).toHaveAttribute(
            'data-layout-mode',
            'debugger'
        )
        await expect(page.getByTestId('analysis-timeline')).toBeHidden()
        await expect(page.getByTestId('analysis-timeline')).toHaveAttribute(
            'hidden',
            ''
        )
        const sourceEditor = page.getByTestId('analysis-source-monaco')
        await expect.soft(sourceEditor).toBeVisible()
        await expect
            .soft(sourceEditor.locator('.view-lines'))
            .toContainText('alpha_v3')
        await expect
            .soft(sourceEditor)
            .toHaveAttribute('data-language', 'python')
        await expect
            .soft(sourceEditor)
            .toHaveAttribute('data-starlark-theme', 'github')
        await takeScreenshot(page, testInfo)
    })

    test('workflow analysis synchronizes timeline, event, and dependency source', async ({
        page,
        testData,
    }) => {
        const workflowId = testData['SCRIPT_ANALYSIS_WORKFLOW_ID']
        const analysisRunId = testData['SCRIPT_ANALYSIS_RUN_ID']
        expect(
            workflowId,
            'SCRIPT_ANALYSIS_WORKFLOW_ID must be seeded by test setup'
        ).toBeTruthy()
        expect(
            analysisRunId,
            'SCRIPT_ANALYSIS_RUN_ID must be seeded by test setup'
        ).toBeTruthy()

        const analysisResponsePromise = page.waitForResponse(
            function (response) {
                return response.url().includes('/api/v1/script/debug?')
            }
        )
        await page.goto(`/script/analysis?workflow_id=${workflowId}`)
        const uploadedAnalysis = await (await analysisResponsePromise).json()
        uploadedAnalysis.workflow_id = 'uploaded-workflow'
        uploadedAnalysis.run_id = 'uploaded-run'
        uploadedAnalysis.workflow_status = 'WORKFLOW_EXECUTION_STATUS_RUNNING'
        delete uploadedAnalysis.workflow_close_time
        const firstFunctionCallIndex = uploadedAnalysis.events.findIndex(
            function isFunctionCall(event: WorkflowAnalysisEvent) {
                return event.type === 'FunctionCall'
            }
        )
        expect(firstFunctionCallIndex).toBeGreaterThan(0)
        uploadedAnalysis.events = uploadedAnalysis.events.slice(
            0,
            firstFunctionCallIndex + 1
        )

        await expect(
            page
                .getByTestId('workflow-analysis-root')
                .getByRole('heading', { name: 'Workflow Analysis' })
        ).toBeVisible()
        const sourceSelect = page.getByTestId('analysis-source-select')
        const sourceLine = page.getByTestId('analysis-source-line')
        const sourceDocumentation = page.getByTestId(
            'analysis-source-documentation'
        )
        const sourceMonaco = page.getByTestId('analysis-source-monaco')
        async function expectSelectedSourceLine(
            lineNumber: number,
            expectedText: string
        ) {
            await expect
                .poll(function readSelectedSourceLine() {
                    return sourceMonaco.evaluate(function readMonacoModel(
                        element,
                        expectedLine
                    ) {
                        const monacoElement = element as HTMLElement & {
                            editor?: {
                                getModel(): {
                                    getAllDecorations(): {
                                        options: { className?: string }
                                        range: { startLineNumber: number }
                                    }[]
                                    getLineContent(line: number): string
                                } | null
                            }
                        }
                        const model = monacoElement.editor?.getModel()
                        const decoration = model
                            ?.getAllDecorations()
                            .find(function isSelectedLine(candidate) {
                                return (
                                    candidate.options.className ===
                                    'selected-starlark-source-line'
                                )
                            })
                        if (!model || !decoration) return null
                        return {
                            lineNumber: decoration.range.startLineNumber,
                            text: model.getLineContent(expectedLine),
                        }
                    }, lineNumber)
                })
                .toEqual({ lineNumber, text: expectedText })
        }
        const eventSlider = page.getByTestId('analysis-event-slider')
        const previousEventButton = page.getByTestId('analysis-previous-event')
        const nextEventButton = page.getByTestId('analysis-next-event')
        const previousHistoryEventButton = page.getByTestId(
            'analysis-previous-history-event'
        )
        const nextHistoryEventButton = page.getByTestId(
            'analysis-next-history-event'
        )
        await expect(previousEventButton).toHaveAttribute(
            'icon-name',
            'chevron'
        )
        await expect(previousEventButton).toHaveAttribute('direction', 'left')
        await expect(nextEventButton).toHaveAttribute('icon-name', 'chevron')
        await expect(nextEventButton).toHaveAttribute('direction', 'right')
        await expect(previousHistoryEventButton).toContainText('⌥')
        await expect(nextHistoryEventButton).toContainText('⌥')
        const analysisRoot = page.getByTestId('workflow-analysis-root')
        await expect(analysisRoot).toHaveJSProperty('tagName', 'MAIN')
        await expect(analysisRoot).toHaveCSS('max-width', '100%')
        const timeline = page.getByTestId('analysis-timeline')
        const debuggerPanel = page.getByTestId('analysis-debugger')
        const analysisLayout = page.getByTestId('analysis-layout')
        const paneDragSurface = page.getByTestId('analysis-pane-drag-surface')
        const paneResizeHandle = page.getByTestId('analysis-pane-resize-handle')
        const showDebuggerButton = page.getByTestId('analysis-show-debugger')
        const showSplitButton = page.getByTestId('analysis-show-split')
        const showTimelineButton = page.getByTestId('analysis-show-timeline')
        const eventNavigation = page.getByRole('region', {
            name: 'Workflow event navigation',
        })
        async function expectScrubberInViewport() {
            await expect.soft(eventNavigation).toBeInViewport({ ratio: 1 })
            await expect.soft(eventSlider).toBeInViewport({ ratio: 1 })
        }
        const timelineFilters = timeline.getByTestId('timeline-filters')
        const timelineSearch = timelineFilters.getByRole('searchbox', {
            name: 'Search timeline',
        })
        const eventTypeFilter = timelineFilters.getByRole('combobox', {
            name: 'Timeline event type',
        })
        const analysisViews = page.getByRole('navigation', {
            name: 'Workflow analysis views',
        })
        const workflowActions = analysisViews.getByTestId(
            'analysis-workflow-actions'
        )
        const copyAnalysisJSON = analysisViews.getByTestId('analysis-copy-json')
        await expect(workflowActions).toHaveAttribute('workflow-id', workflowId)
        await expect(workflowActions).toHaveAttribute('run-id', analysisRunId)
        await page.getByTestId('analysis-json-menu-toggle').click()
        await copyAnalysisJSON.click()
        const copyTooltip = page
            .getByTestId('shared-tooltip')
            .filter({ hasText: 'Copied' })
        await expect(copyTooltip).toHaveCSS('opacity', '1')
        await expect(copyTooltip).toHaveText('Copied')
        await expect(page.getByRole('heading', { name: 'Copied' })).toHaveCount(
            0
        )
        await expect(page.getByTestId('workflow-identity')).toHaveText(
            `${workflowId}/${analysisRunId}`
        )
        await expect(
            analysisViews.getByTestId('analysis-workflow-status')
        ).toHaveText('COMPLETED')
        await expect(
            analysisViews.getByTestId('analysis-workflow-duration')
        ).toHaveText(/Duration: \d+(?:d|h|m|s)/)
        await expect
            .soft(page.getByRole('link', { name: 'Workflows', exact: true }))
            .toHaveAttribute('href', '/indexer/workflow_runs')
        await expect(sourceSelect).toHaveValue('analysis-root.star')
        await expect.soft(sourceDocumentation).toBeEnabled()
        await expect
            .soft(sourceDocumentation)
            .toHaveAccessibleName('Open Starlark docs')
        await expect(sourceMonaco).toHaveAttribute('data-language', 'python')
        await expect(sourceSelect.getByRole('option')).toHaveCount(2)
        const registerWorkflowLine = await sourceMonaco.evaluate(
            function findRegisterWorkflowLine(element) {
                const monacoElement = element as HTMLElement & {
                    editor?: {
                        getModel(): { getValue(): string } | null
                    }
                }
                const source = monacoElement.editor?.getModel()?.getValue()
                const lineIndex = source
                    ?.split('\n')
                    .findIndex(function isRegistrationLine(line) {
                        return line.includes('register_workflow(analysis_main)')
                    })
                if (lineIndex === undefined || lineIndex < 0) {
                    throw new Error(
                        'Expected the root script to register analysis_main.'
                    )
                }
                return lineIndex + 1
            }
        )
        await expect(sourceLine).toHaveText(`Line ${registerWorkflowLine}`)
        await expectSelectedSourceLine(
            registerWorkflowLine,
            'register_workflow(analysis_main)'
        )
        await expect(analysisLayout).toHaveAttribute(
            'data-layout-mode',
            'split'
        )
        const rootFillsPage = await analysisRoot.evaluate(
            function rootMatchesPageWidth(element) {
                const parent = element.parentElement
                if (!parent) return false
                return (
                    Math.abs(
                        element.getBoundingClientRect().width -
                            parent.getBoundingClientRect().width
                    ) < 1
                )
            }
        )
        expect(rootFillsPage).toBe(true)
        await expect
            .soft(paneResizeHandle)
            .toHaveAttribute(
                'aria-label',
                'Resize timeline and event viewer panes'
            )

        const initialTimelineHeight = await timeline.evaluate(
            function readTimelineHeight(element) {
                return element.getBoundingClientRect().height
            }
        )
        const paneDragSurfaceBox = await paneDragSurface.boundingBox()
        expect(paneDragSurfaceBox).not.toBeNull()
        await page.mouse.move(
            paneDragSurfaceBox!.x + 16,
            paneDragSurfaceBox!.y + paneDragSurfaceBox!.height / 2
        )
        await page.mouse.down()
        await page.mouse.move(
            paneDragSurfaceBox!.x + 16,
            paneDragSurfaceBox!.y + paneDragSurfaceBox!.height / 2 - 80,
            { steps: 5 }
        )
        await page.mouse.up()
        await expect
            .poll(function readResizedTimelineHeight() {
                return timeline.evaluate(function readTimelineHeight(element) {
                    return element.getBoundingClientRect().height
                })
            })
            .toBeLessThan(initialTimelineHeight - 40)
        await showSplitButton.click()
        await expectScrubberInViewport()

        await showTimelineButton.click()
        await expectScrubberInViewport()
        await nextEventButton.click()
        await expect.soft(eventSlider).toHaveValue('1')
        await previousEventButton.click()
        await expect.soft(eventSlider).toHaveValue('0')
        await expect(analysisLayout).toHaveAttribute(
            'data-layout-mode',
            'timeline'
        )
        await expect(debuggerPanel).toBeHidden()
        await expect(debuggerPanel).toHaveAttribute('hidden', '')
        await showSplitButton.click()
        await expectScrubberInViewport()
        await expect(debuggerPanel).toBeVisible()
        await expect(debuggerPanel).not.toHaveAttribute('hidden', '')

        await timelineSearch.fill('analysis_helper')
        await showDebuggerButton.click()
        await expectScrubberInViewport()
        await expect(analysisLayout).toHaveAttribute(
            'data-layout-mode',
            'debugger'
        )
        await expect(timeline).toBeHidden()
        await expect(timeline).toHaveAttribute('hidden', '')
        await showSplitButton.click()
        await expectScrubberInViewport()
        await expect(timeline).toBeVisible()
        await expect(timeline).not.toHaveAttribute('hidden', '')
        await expect(timelineSearch).toHaveValue('analysis_helper')
        await timelineSearch.fill('')
        await expect(eventSlider).toHaveValue('0')

        await sourceMonaco
            .getByText('register_workflow', { exact: true })
            .hover()
        await expect(
            sourceMonaco.locator('.monaco-hover', {
                hasText: 'register_workflow',
            })
        ).toBeVisible()
        await page.keyboard.press('Escape')
        await expect(previousEventButton).toHaveAttribute(
            'aria-disabled',
            'true'
        )
        await expect(nextEventButton).toHaveAttribute('aria-disabled', 'false')
        await nextEventButton.click()
        await expect(eventSlider).toHaveValue('1')
        await expect(previousEventButton).toHaveAttribute(
            'aria-disabled',
            'false'
        )
        await previousEventButton.click()
        await expect(eventSlider).toHaveValue('0')
        await expect(previousEventButton).toHaveAttribute(
            'aria-disabled',
            'true'
        )
        for (
            let setupEventIndex = 0;
            setupEventIndex < 4;
            setupEventIndex += 1
        ) {
            await expect(eventSlider).toHaveValue(String(setupEventIndex))
            await expect(sourceLine).toHaveText(`Line ${registerWorkflowLine}`)
            await expectSelectedSourceLine(
                registerWorkflowLine,
                'register_workflow(analysis_main)'
            )
            if (setupEventIndex < 3) {
                await eventSlider.press('ArrowRight')
            }
        }
        await expect(timelineSearch).toBeVisible()
        await expect(eventTypeFilter).toHaveValue('')
        await expect
            .soft(timeline.getByTestId('timeline-filter-count'))
            .toHaveText(/\d+ items?/)
        const collapseExpandAll = timelineFilters.getByTestId(
            'timeline-collapse-expand-all'
        )
        await expect.soft(collapseExpandAll).toHaveText('Collapse All')
        await collapseExpandAll.click()
        await expect.soft(collapseExpandAll).toHaveText('Expand All')
        await collapseExpandAll.click()
        await expect.soft(collapseExpandAll).toHaveText('Collapse All')

        await timelineSearch.fill('analysis_helper')
        await expect(
            timeline.getByTestId('timeline-row').filter({
                hasText: 'analysis_helper',
            })
        ).toBeVisible()
        await expect(
            timeline.getByTestId('timeline-row').filter({
                hasText: 'query_signals',
            })
        ).toHaveCount(0)
        await timelineFilters.getByTestId('timeline-filter-clear').click()
        await expect(timelineSearch).toHaveValue('')

        await eventTypeFilter.selectOption('Function')
        await expect(eventTypeFilter).toHaveValue('Function')
        await timelineFilters.getByTestId('timeline-filter-clear').click()
        await expect(eventTypeFilter).toHaveValue('')

        await clickTimelineRow(
            timeline
                .getByTestId('timeline-row')
                .filter({ hasText: 'analysis_helper' })
        )
        const timelineItemDetails = timeline.getByRole('complementary', {
            name: 'Timeline item details',
        })
        await expect(timelineItemDetails).toBeVisible()
        await expect(timelineItemDetails).toContainText(
            'Function: analysis_helper'
        )
        await expect(timelineItemDetails).toContainText('Timing Information')
        await expect(sourceSelect).toHaveValue('analysis-root.star')
        await expect(sourceLine).toHaveText('Line 5')
        await expectSelectedSourceLine(
            5,
            '    result = analysis_helper("value")'
        )
        await expect(
            page.getByRole('complementary', {
                name: 'Selected event details',
            })
        ).toContainText('analysis_helper')
        await timelineItemDetails
            .getByLabel('Close timeline item details', { exact: true })
            .click()
        await expect(timelineItemDetails).toHaveCount(0)

        const maximumEventIndex = Number(await eventSlider.getAttribute('max'))
        for (let index = 0; index <= maximumEventIndex; index += 1) {
            if ((await sourceSelect.inputValue()) === 'analysis-helper.star') {
                break
            }
            await eventSlider.press('ArrowRight')
        }

        await expect(sourceSelect).toHaveValue('analysis-helper.star')
        await expect(sourceLine).toHaveText('Line 3')
        await expectSelectedSourceLine(3, '    normalized = str(value)')
        await expect(
            timeline.getByTestId('timeline-row').filter({ hasText: 'str' })
        ).toHaveAttribute('data-selected', 'true')

        const nodeHistoryMarker = page.getByTestId(
            'analysis-node-history-marker'
        )
        await expect(nodeHistoryMarker).toHaveCount(1)
        await expect(nodeHistoryMarker).toHaveAttribute(
            'aria-label',
            /Jump to node history DIAGNOSED for analysis-node/
        )
        const nodeHistoryMarkerRenderer = nodeHistoryMarker.getByTestId(
            'analysis-node-history-marker-renderer'
        )
        await expect(nodeHistoryMarkerRenderer).toBeVisible()
        await expect(nodeHistoryMarkerRenderer).toHaveAttribute(
            'renderer',
            'dot'
        )
        await expect(nodeHistoryMarkerRenderer).toHaveAttribute(
            'data-color',
            'purple-violet'
        )
        await expect(nodeHistoryMarkerRenderer).toHaveCSS('height', '12px')
        await expect(nodeHistoryMarkerRenderer).toHaveCSS('width', '12px')
        await expect
            .configure({ soft: true })
            .poll(async function checkpointAlignsWithScrubber() {
                const markerBounds =
                    await nodeHistoryMarkerRenderer.boundingBox()
                const sliderBounds = await eventSlider.boundingBox()
                if (!markerBounds || !sliderBounds)
                    return Number.POSITIVE_INFINITY
                return Math.abs(
                    markerBounds.y +
                        markerBounds.height / 2 -
                        (sliderBounds.y + sliderBounds.height / 2)
                )
            })
            .toBeLessThan(1)
        const timelineColor = await eventNavigation.evaluate(
            function getTimelineColor(element) {
                const reference = document.createElement('span')
                reference.style.backgroundColor =
                    'var(--nve-ref-color-purple-violet-900)'
                element.appendChild(reference)
                const color = getComputedStyle(reference).backgroundColor
                reference.remove()
                return color
            }
        )
        await expect
            .soft(nodeHistoryMarkerRenderer)
            .toHaveCSS('background-color', timelineColor)
        await nodeHistoryMarkerRenderer.hover()
        const nodeHistoryPopover = page.getByTestId('timeline-event-popover')
        await expect(nodeHistoryPopover).toHaveCSS('opacity', '1')
        await expect(nodeHistoryPopover).toContainText('Diagnosed')
        await expect(nodeHistoryPopover).toContainText(
            'Hostname: analysis-node'
        )
        await expect(
            nodeHistoryPopover.getByTestId('timeline-event-popover-time')
        ).toHaveAttribute('format', 'full')
        await page.getByRole('heading', { name: 'Script source' }).hover()
        await expect(nodeHistoryPopover).toHaveCount(0)
        const nodeHistoryEventIndex =
            await nodeHistoryMarker.getAttribute('data-event-index')
        expect(nodeHistoryEventIndex).not.toBeNull()
        await nodeHistoryMarker.click()
        await expect(eventSlider).toHaveValue(nodeHistoryEventIndex || '')
        await expect(sourceSelect).toHaveValue('analysis-root.star')
        await expect(sourceLine).toHaveText('Line 7')
        await expectSelectedSourceLine(
            7,
            '    history.record_v2("analysis-cluster", "analysis-node", "DIAGNOSED")'
        )
        await expect(
            timeline
                .getByTestId('timeline-row')
                .filter({ hasText: /^\d+record$/ })
        ).toHaveAttribute('data-selected', 'true')

        await page.getByTestId('analysis-json-menu-toggle').click()
        await page.getByTestId('analysis-upload-toggle').click()
        const uploadPanel = page.getByTestId('analysis-upload-panel')
        await expect(uploadPanel).toBeVisible()
        const uploadJsonInput = uploadPanel.getByRole('textbox', {
            name: 'Raw workflow analysis JSON',
        })
        await uploadJsonInput.fill('{}')
        await uploadPanel.getByLabel('Close JSON upload').click()
        await expect(uploadPanel).toHaveCount(0)
        await page.getByTestId('analysis-json-menu-toggle').click()
        await page.getByTestId('analysis-upload-toggle').click()
        await expect(uploadJsonInput).toHaveValue('{}')
        await page.getByTestId('analysis-upload-load').click()
        await expect(page.getByTestId('analysis-upload-error')).toContainText(
            'Uploaded JSON must contain a non-empty events array.'
        )
        const denseNodeHistoryEvents = [
            ['ENTERED_BREAKFIX', 'yellow-amber'],
            ['DIAGNOSED', 'purple-violet'],
            ['AUTOMATED_REMEDIATION', 'purple-lavender'],
            ['VALIDATION', 'lime-pear'],
            ['REPAIR', 'yellow-nova'],
            ['ASSIGNED_TO_ENGINEER', 'pink-rose'],
            ['ASSIGNED_TO_OPERATOR', 'blue-cobalt'],
            ['ASSIGNED_TO_PROVIDER', 'teal-cyan'],
            ['EXITED_BREAKFIX', 'green-grass'],
            ['QUARANTINE', 'pink-magenta'],
            ['SCREENTEST', 'gray-slate'],
            ['SEEN', 'teal-seafoam'],
            ['UNSEEN', 'orange-pumpkin'],
            ['GPURTM_FAILURE_PREDICTED', 'red'],
            ['VALIDATION', 'lime-pear'],
            ['REPAIR', 'yellow-nova'],
            ['ASSIGNED_TO_PROVIDER', 'teal-cyan'],
            ['VALIDATION', 'lime-pear'],
        ] as const
        const denseActivityEvents = denseNodeHistoryEvents.flatMap(
            function buildNodeHistoryActivity([eventType], historyIndex) {
                const sequenceID = historyIndex * 2 + 1
                const timestamp = new Date(
                    Date.UTC(2026, 7, 27, 10, historyIndex)
                ).toISOString()
                return [
                    {
                        sequence_id: sequenceID,
                        type: 'ActivityStart',
                        details: {
                            activityType: 'history/record',
                            args: [
                                {
                                    EventType: eventType,
                                    Hostname: 'test-node',
                                    OccurredAt: timestamp,
                                    RunID: 'uploaded-run',
                                    WorkflowID: 'uploaded-workflow',
                                },
                            ],
                        },
                        timing: { timestamp },
                    },
                    {
                        sequence_id: sequenceID + 1,
                        type: 'ActivityComplete',
                        details: {
                            activityStartSequenceID: sequenceID,
                            activityType: 'history/record',
                        },
                        timing: { timestamp },
                    },
                ]
            }
        )
        const densePaddingEvents = Array.from(
            { length: 200 },
            function buildPaddingEvent(_, paddingIndex) {
                const timestamp = new Date(
                    Date.UTC(2026, 7, 27, 11, paddingIndex)
                ).toISOString()
                return {
                    sequence_id: denseActivityEvents.length + paddingIndex + 1,
                    type: 'Padding',
                    details: {},
                    timing: { timestamp },
                }
            }
        )
        const failedFunctionSequenceID =
            denseActivityEvents.length + densePaddingEvents.length + 1
        const denseAnalysis = {
            ...uploadedAnalysis,
            events: [
                ...denseActivityEvents,
                ...densePaddingEvents,
                {
                    sequence_id: failedFunctionSequenceID,
                    type: 'FunctionCall',
                    details: {
                        args: [],
                        functionName: 'failed_step',
                        kwargs: {},
                        position: 'analysis-root.star:3:1',
                    },
                    timing: { timestamp: '2026-08-27T10:19:00.000Z' },
                },
                {
                    sequence_id: failedFunctionSequenceID + 1,
                    type: 'FunctionError',
                    details: {
                        error: `test failure ${'x'.repeat(2048)}`,
                        functionCallSequenceID: failedFunctionSequenceID,
                    },
                    timing: { timestamp: '2026-08-27T10:19:01.000Z' },
                },
            ],
        }
        await uploadJsonInput.fill(JSON.stringify(denseAnalysis))
        await page.getByTestId('analysis-upload-load').click()

        await expect(uploadPanel).toHaveCount(0)
        await expect(page.getByTestId('workflow-identity')).toHaveText(
            'uploaded-workflow/uploaded-run'
        )
        await expect(
            analysisViews.getByTestId('analysis-workflow-status')
        ).toHaveText('RUNNING')
        await expect(workflowActions).toHaveCount(0)
        await expect(eventSlider).toHaveValue('0')
        await expect(sourceSelect).toHaveValue('analysis-root.star')
        await expect(sourceLine).toHaveText(`Line ${registerWorkflowLine}`)
        await expectSelectedSourceLine(
            registerWorkflowLine,
            'register_workflow(analysis_main)'
        )
        const denseNodeHistoryMarkers = page.getByTestId(
            'analysis-node-history-marker'
        )
        const denseNodeHistoryRenderers = page.getByTestId(
            'analysis-node-history-marker-renderer'
        )
        await expect(denseNodeHistoryMarkers).toHaveCount(
            denseNodeHistoryEvents.length
        )
        await expect(denseNodeHistoryRenderers).toHaveCount(
            denseNodeHistoryEvents.length
        )
        await expect
            .poll(function measureMinimumMarkerSpacing() {
                return denseNodeHistoryMarkers.evaluateAll(
                    function findMinimumSpacing(markers) {
                        const centers = markers.map(
                            function findCenter(marker) {
                                const bounds = marker.getBoundingClientRect()
                                return bounds.left + bounds.width / 2
                            }
                        )
                        return Math.min(
                            ...centers
                                .slice(1)
                                .map(function findSpacing(center, index) {
                                    return center - centers[index]
                                })
                        )
                    }
                )
            })
            .toBeGreaterThanOrEqual(20)
        await expect(previousHistoryEventButton).toHaveAttribute(
            'aria-disabled',
            'true'
        )
        await nextHistoryEventButton.click()
        await expect(eventSlider).toHaveValue('2')
        await nextHistoryEventButton.click()
        await expect(eventSlider).toHaveValue('4')
        await previousHistoryEventButton.click()
        await expect(eventSlider).toHaveValue('2')
        await eventSlider.press('Alt+ArrowRight')
        await expect(eventSlider).toHaveValue('4')
        await eventSlider.press('Alt+ArrowLeft')
        await expect(eventSlider).toHaveValue('2')
        for (const [
            historyIndex,
            [, color],
        ] of denseNodeHistoryEvents.entries()) {
            const renderer = denseNodeHistoryRenderers.nth(historyIndex)
            await expect.soft(renderer).toBeVisible()
            await expect.soft(renderer).toHaveAttribute('data-color', color)
        }
        const selectedHistoryMarker = denseNodeHistoryMarkers.nth(7)
        await expect(selectedHistoryMarker).toHaveAttribute(
            'data-event-index',
            '14'
        )
        await selectedHistoryMarker.click()
        await expect(eventSlider).toHaveValue('14')

        const timelineErrorNavigation = timelineFilters.getByTestId(
            'timeline-error-navigation'
        )
        const analysisWidthBeforeError = await analysisLayout.evaluate(
            function readAnalysisWidth(element) {
                return element.getBoundingClientRect().width
            }
        )
        await expect(
            timelineErrorNavigation.getByTestId(
                'timeline-error-navigation-status'
            )
        ).toHaveText('1 errors')
        await timelineErrorNavigation
            .getByLabel('Navigate to first timeline error', { exact: true })
            .click()
        await expect(eventSlider).toHaveValue(
            String(denseActivityEvents.length + densePaddingEvents.length)
        )
        await expect(timelineItemDetails).toContainText(
            'FunctionError: failed_step'
        )
        await expect(timelineItemDetails).toContainText('test failure')
        await expect
            .poll(function readAnalysisWidthAfterError() {
                return analysisLayout.evaluate(
                    function readAnalysisWidth(element) {
                        return element.getBoundingClientRect().width
                    }
                )
            })
            .toBe(analysisWidthBeforeError)
        expect(
            await page.evaluate(function pageHasNoHorizontalOverflow() {
                return (
                    document.documentElement.scrollWidth <=
                    document.documentElement.clientWidth
                )
            })
        ).toBe(true)

        const chainWorkflowID = 'workflow-run-chain'
        const currentRunID = 'current-run'
        const previousRunID = 'previous-run'
        const currentRunAnalysis = {
            ...uploadedAnalysis,
            workflow_execution_info: {
                workflow_id: chainWorkflowID,
                run_id: currentRunID,
                previous_run_id: previousRunID,
            },
        }
        const previousRunAnalysis = {
            ...uploadedAnalysis,
            workflow_execution_info: {
                workflow_id: chainWorkflowID,
                run_id: previousRunID,
            },
        }
        await page.route(
            '**/api/v1/script/debug?**',
            async function routeRun(route) {
                const requestedRunID = new URL(
                    route.request().url()
                ).searchParams.get('run_id')
                await route.fulfill({
                    json:
                        requestedRunID === previousRunID
                            ? previousRunAnalysis
                            : currentRunAnalysis,
                })
            }
        )
        await page.goto(
            `/script/analysis?workflow_id=${chainWorkflowID}&run_id=${currentRunID}&tenant=default`
        )
        const previousRunLink = page.getByTestId('analysis-previous-run')
        await expect(previousRunLink).toHaveText('Open Prior Workflow Run')
        await expect(previousRunLink).toHaveAccessibleName(
            `Open prior workflow run ${previousRunID}`
        )
        await expect(previousRunLink).toHaveAttribute(
            'title',
            `Run ID: ${previousRunID}`
        )
        await expect(previousRunLink).toHaveAttribute(
            'href',
            `/script/analysis?workflow_id=${chainWorkflowID}&run_id=${previousRunID}&tenant=default`
        )
        await previousRunLink.click()
        await expect(page).toHaveURL(
            `/script/analysis?workflow_id=${chainWorkflowID}&run_id=${previousRunID}&tenant=default`
        )
        await expect(page.getByTestId('workflow-identity')).toHaveText(
            `${chainWorkflowID}/${previousRunID}`
        )
        await expect(page.getByTestId('analysis-previous-run')).toHaveCount(0)

        await page.unroute('**/api/v1/script/debug?**')
        const unavailableMessage =
            'Requested workflow history was not found and may have passed its retention period.'
        await page.route(
            '**/api/v1/script/debug?**',
            async function routeUnavailableAnalysis(route) {
                await route.fulfill({
                    body: JSON.stringify({ error: unavailableMessage }),
                    contentType: 'text/plain',
                    status: 500,
                })
            }
        )
        await withExpectedConsoleErrors(
            page,
            async function verifyUnavailableAnalysisImport() {
                await page.goto(
                    '/script/analysis?workflow_id=unavailable-workflow&run_id=unavailable-run'
                )
                const loadError = page.getByTestId('analysis-load-error')
                await expect
                    .soft(loadError)
                    .toContainText('Unable to display workflow analysis')
                await expect.soft(loadError).toContainText(unavailableMessage)
                await expect
                    .soft(loadError)
                    .toContainText(
                        'You can also upload an analysis JSON file below.'
                    )
                const unavailableUploadPanel = page.getByTestId(
                    'analysis-upload-panel'
                )
                await expect(unavailableUploadPanel).toBeVisible()
                await unavailableUploadPanel
                    .getByRole('textbox', {
                        name: 'Raw workflow analysis JSON',
                    })
                    .fill(JSON.stringify(uploadedAnalysis))
                await page.getByTestId('analysis-upload-load').click()
                await expect(page.getByTestId('workflow-identity')).toHaveText(
                    'uploaded-workflow/uploaded-run'
                )
            },
            {
                expectedErrors: [
                    /Failed to load resource: the server responded with a status of 500/,
                ],
            }
        )
    })

    test('production-derived workflow synchronizes representative events', async ({
        page,
    }) => {
        const productionDerivedAnalysis = await loadProductionDerivedAnalysis()
        const errorEventIndexes = [1200, 3462, 5800]
        const errorEventIndexSet = new Set(errorEventIndexes)
        const events = productionDerivedAnalysis.events.map(
            function addSanitizedFailureDetails(event, eventIndex) {
                if (!errorEventIndexSet.has(eventIndex)) return event
                return {
                    ...event,
                    timing: {
                        ...event.timing,
                        failure_details: {
                            message: 'Sanitized test failure',
                        },
                    },
                }
            }
        )
        productionDerivedAnalysis.events = events

        const availableSourceNames = new Set<string>([
            productionDerivedAnalysis.script_name,
        ])
        for (const event of events) {
            const dependencies = event.details.result?.DependencyScripts
            for (const sourceName of Object.keys(dependencies || {})) {
                availableSourceNames.add(sourceName)
            }
        }
        const expectedSourceNames = buildExpectedSourceNames(
            events,
            productionDerivedAnalysis.script_name,
            availableSourceNames
        )

        const expectedNavigationStates = events.map(
            function buildState(event, eventIndex) {
                const selectedTimelineSequenceID = timelineSequenceID(event)
                expect(
                    selectedTimelineSequenceID,
                    `event ${event.sequence_id} must link to a timeline row`
                ).toBeDefined()
                return {
                    eventIndex: String(eventIndex),
                    eventSequenceID: String(event.sequence_id),
                    requestedSequenceID: String(event.sequence_id),
                    sourceName: expectedSourceNames[eventIndex],
                    timelineSequenceID: String(selectedTimelineSequenceID),
                }
            }
        )

        await page.route(
            '**/api/v1/script/debug?**',
            async function fulfillSanitizedAnalysis(route) {
                await route.fulfill({ json: productionDerivedAnalysis })
            }
        )
        await page.goto(
            '/script/analysis?workflow_id=sanitized-workflow&run_id=sanitized-run'
        )

        const eventSlider = page.getByTestId('analysis-event-slider')
        const analysisRoot = page.getByTestId('workflow-analysis-root')
        await expect(eventSlider).toHaveAttribute(
            'max',
            String(events.length - 1)
        )
        const errorMarkers = page.getByTestId('analysis-error-marker')
        await expect(errorMarkers).toHaveCount(errorEventIndexes.length)

        async function readNavigationState() {
            return analysisRoot.evaluate(function readState(root) {
                const eventSlider = root.querySelector<HTMLInputElement>(
                    '[data-testid="analysis-event-slider"]'
                )
                const eventDetails = root.querySelector<HTMLElement>(
                    '[data-testid="selected-event-details"]'
                )
                const sourceSelect = root.querySelector<HTMLSelectElement>(
                    '[data-testid="analysis-source-select"]'
                )
                const timeline = root.querySelector<HTMLElement>(
                    '[data-testid="workflow-timeline"]'
                )
                if (
                    !eventSlider ||
                    !eventDetails ||
                    !sourceSelect ||
                    !timeline
                ) {
                    throw new Error('workflow analysis controls are missing')
                }
                return {
                    eventIndex: eventSlider.value,
                    eventSequenceID: eventDetails.dataset.eventSequenceId,
                    requestedSequenceID: timeline.dataset.selectedSequenceId,
                    sourceName: sourceSelect.value,
                    timelineSequenceID:
                        timeline.dataset.selectedTimelineSequenceId,
                } satisfies WorkflowNavigationState
            })
        }

        async function expectNavigationState(eventIndex: number) {
            const expectedState = expectedNavigationStates[eventIndex]
            await expect
                .poll(readNavigationState, {
                    message: `event ${expectedState.eventSequenceID} navigation state`,
                })
                .toEqual(expectedState)
        }

        await eventSlider.press('Home')
        await expectNavigationState(0)
        await eventSlider.press('ArrowRight')
        await expectNavigationState(1)

        const dependencyEventIndex = 41
        await page
            .getByTestId('timeline-filters')
            .getByRole('searchbox', { name: 'Search timeline' })
            .fill('function_007')
        await page
            .getByTestId('timeline-row')
            .filter({ hasText: 'function_007' })
            .first()
            .click()
        await expectNavigationState(dependencyEventIndex)

        for (const [markerIndex, eventIndex] of errorEventIndexes.entries()) {
            const marker = errorMarkers.nth(markerIndex)
            await expect(marker).toHaveAttribute(
                'data-event-index',
                String(eventIndex)
            )
            await marker.click()
            await expectNavigationState(eventIndex)
        }

        await eventSlider.press('End')
        await expectNavigationState(events.length - 1)
    })

    test('workflow analysis refresh preserves navigation and stops for completed or uploaded data', async ({
        page,
    }) => {
        const analysis = await loadProductionDerivedAnalysis()
        let responseData = {
            ...analysis,
            events: analysis.events.slice(0, 20),
            workflow_status: 'RUNNING',
            workflow_close_time: null,
        }
        let requestCount = 0
        let responseDelay = Promise.resolve()
        await page.clock.install()
        await page.route(
            '**/api/v1/script/debug?**',
            async function serveAnalysis(route) {
                requestCount += 1
                const data = responseData
                await responseDelay
                await route.fulfill({ json: data })
            }
        )
        const analysisURL =
            '/script/analysis?workflow_id=refresh-workflow&run_id=refresh-run'
        await page.goto(analysisURL)
        const slider = page.getByTestId('analysis-event-slider')
        const refresh = page.getByTestId('analysis-refresh')
        const layout = page.getByTestId('analysis-layout')
        const status = page.getByTestId('analysis-workflow-status')
        await expect(slider).toHaveAttribute('max', '19')
        await slider.focus()
        await slider.press('End')
        await page.getByTestId('analysis-show-debugger').click()

        await test.step('manual and automatic refresh retain selection and layout', async () => {
            responseData = {
                ...responseData,
                events: analysis.events.slice(0, 30),
            }
            await refresh.click()
            await expect(slider).toHaveAttribute('max', '29')
            await expect.soft(slider).toHaveValue('19')
            await expect
                .soft(layout)
                .toHaveAttribute('data-layout-mode', 'debugger')

            responseData = {
                ...responseData,
                events: analysis.events.slice(0, 40),
            }
            await page.clock.fastForward(30_000)
            await expect(slider).toHaveAttribute('max', '39')
            await expect.soft(slider).toHaveValue('19')
            await expect
                .soft(layout)
                .toHaveAttribute('data-layout-mode', 'debugger')
        })

        await test.step('failed refresh keeps existing analysis and retries', async () => {
            responseData = { ...responseData, events: [] }
            await refresh.click()
            await expectNotification(page, {
                title: 'Unable to refresh workflow analysis',
            })
            await expect.soft(slider).toHaveAttribute('max', '39')
            await expect.soft(slider).toHaveValue('19')
            await expect
                .soft(page.getByTestId('analysis-load-error'))
                .toHaveCount(0)

            responseData = {
                ...responseData,
                events: analysis.events.slice(0, 50),
                workflow_status: 'COMPLETED',
            }
            await page.clock.fastForward(30_000)
            await expect(status).toHaveText('COMPLETED')
            await expect.soft(slider).toHaveAttribute('max', '49')
            await expect.soft(refresh).toHaveCount(0)
            const completedRequestCount = requestCount
            await page.clock.fastForward(60_000)
            expect.soft(requestCount).toBe(completedRequestCount)
        })

        await test.step('upload ignores an in-flight refresh and disables polling', async () => {
            responseData = { ...responseData, workflow_status: 'RUNNING' }
            await page.goto(analysisURL)
            await expect(slider).toHaveAttribute('max', '49')
            let releaseResponse!: () => void
            responseDelay = new Promise<void>(function delayResponse(resolve) {
                releaseResponse = resolve
            })
            const requestsBeforeRefresh = requestCount
            await refresh.click()
            await expect
                .poll(function readRequestCount() {
                    return requestCount
                })
                .toBe(requestsBeforeRefresh + 1)
            await expect.soft(refresh).toHaveText('Refreshing…')
            await expect.soft(refresh).toHaveAttribute('disabled', '')
            await page.clock.fastForward(60_000)
            expect.soft(requestCount).toBe(requestsBeforeRefresh + 1)

            await page.getByTestId('analysis-json-menu-toggle').click()
            await page.getByTestId('analysis-upload-toggle').click()
            await page
                .getByRole('textbox', { name: 'Raw workflow analysis JSON' })
                .fill(
                    JSON.stringify({
                        ...responseData,
                        workflow_id: 'uploaded-refresh-workflow',
                        events: analysis.events.slice(0, 10),
                    })
                )
            await page.getByTestId('analysis-upload-load').click()
            await expect(slider).toHaveAttribute('max', '9')
            const pendingResponse = page.waitForResponse(
                '**/api/v1/script/debug?**'
            )
            releaseResponse()
            await (await pendingResponse).finished()
            await page.clock.fastForward(60_000)
            await expect.soft(slider).toHaveAttribute('max', '9')
            await expect.soft(status).toHaveText('RUNNING')
            await expect.soft(refresh).toHaveCount(0)
            expect.soft(requestCount).toBe(requestsBeforeRefresh + 1)
        })
    })

    test('workflow analysis refresh preserves source, collapsed rows, and selection after hash navigation', async ({
        page,
        testData,
    }) => {
        let analysis:
            | Awaited<ReturnType<typeof loadProductionDerivedAnalysis>>
            | undefined
        let responseDelay = Promise.resolve()
        await page.clock.install()
        await page.route(
            '**/api/v1/script/debug?**',
            async function serveRunningAnalysis(route) {
                if (!analysis) {
                    const response = await route.fetch()
                    analysis = await response.json()
                }
                await responseDelay
                await route.fulfill({
                    json: {
                        ...analysis,
                        workflow_status: 'RUNNING',
                        workflow_close_time: null,
                    },
                })
            }
        )
        const url = `/script/analysis?workflow_id=${testData['SCRIPT_ANALYSIS_WORKFLOW_ID']}&run_id=${testData['SCRIPT_ANALYSIS_RUN_ID']}`
        await page.goto(url)
        const timeline = page.getByTestId('analysis-timeline')
        const helperRow = timeline
            .getByTestId('timeline-row')
            .filter({ hasText: 'analysis_helper' })
        await clickTimelineRow(helperRow)
        expect(analysis).toBeDefined()
        const mainIndex = analysis!.events.findIndex(function isMain(event) {
            return (
                event.type === 'FunctionCall' &&
                event.details.functionName === 'analysis_main'
            )
        })
        expect(mainIndex).toBeGreaterThanOrEqual(0)
        const helperHash = await helperRow
            .getByRole('link')
            .getAttribute('href')
        expect(helperHash).toMatch(/^#L\d+$/)
        const slider = page.getByTestId('analysis-event-slider')
        const sourceSelect = page.getByTestId('analysis-source-select')
        const details = page.getByTestId('timeline-item-details')
        const rawDetails = page.getByTestId('selected-event-details')
        const refresh = page.getByTestId('analysis-refresh')

        async function refreshAndWait(automatic: boolean) {
            let releaseRefresh!: () => void
            responseDelay = new Promise<void>(function holdRefresh(resolve) {
                releaseRefresh = resolve
            })
            if (automatic) {
                await page.clock.fastForward(30_000)
            } else {
                await refresh.click()
            }
            await expect(refresh).toHaveText('Refreshing…')
            releaseRefresh()
            await expect(refresh).toHaveText('Refresh Analysis')
        }

        await test.step('scrubber selection takes precedence over an older row hash on refresh', async () => {
            await slider.focus()
            await slider.press('Home')
            for (let index = 0; index < mainIndex; index += 1) {
                await slider.press('ArrowRight')
            }
            await expect(
                details.getByRole('heading', {
                    name: 'Function: analysis_main',
                    exact: true,
                })
            ).toBeVisible()
            for (const automatic of [false, true]) {
                await refreshAndWait(automatic)
                await expect
                    .soft(
                        details.getByRole('heading', {
                            name: 'Function: analysis_main',
                            exact: true,
                        })
                    )
                    .toBeVisible()
                await expect
                    .soft(rawDetails)
                    .toHaveAttribute(
                        'data-event-sequence-id',
                        String(analysis!.events[mainIndex].sequence_id)
                    )
                await expect.soft(slider).toHaveValue(String(mainIndex))
            }
        })

        await test.step('manual source and collapsed rows survive identical data refreshes', async () => {
            await sourceSelect.selectOption('analysis-helper.star')
            await page.getByTestId('timeline-collapse-expand-all').click()
            await expect(helperRow).toHaveCount(0)
            for (const automatic of [false, true]) {
                await refreshAndWait(automatic)
                await expect
                    .soft(sourceSelect)
                    .toHaveValue('analysis-helper.star')
                await expect.soft(helperRow).toHaveCount(0)
            }
        })

        await test.step('explicit event navigation still selects its source', async () => {
            await slider.press('ArrowRight')
            await expect.soft(sourceSelect).toHaveValue('analysis-root.star')
        })

        await test.step('opening a hash link synchronizes the initial selection', async () => {
            await page.goto(`${url}${helperHash}`)
            await expect(
                details.getByRole('heading', {
                    name: 'Function: analysis_helper',
                    exact: true,
                })
            ).toBeVisible()
            const helperIndex = analysis!.events.findIndex(
                function isHelper(event) {
                    return (
                        event.type === 'FunctionCall' &&
                        event.details.functionName === 'analysis_helper'
                    )
                }
            )
            expect(helperIndex).toBeGreaterThanOrEqual(0)
            await expect.soft(slider).toHaveValue(String(helperIndex))
            await expect
                .soft(rawDetails)
                .toHaveAttribute(
                    'data-event-sequence-id',
                    String(analysis!.events[helperIndex].sequence_id)
                )
        })
        await test.step('upload starts a fresh inspection even with the same run identity', async () => {
            await sourceSelect.selectOption('analysis-helper.star')
            await page.getByTestId('timeline-collapse-expand-all').click()
            await expect(helperRow).toHaveCount(0)
            await page.getByTestId('analysis-json-menu-toggle').click()
            await page.getByTestId('analysis-upload-toggle').click()
            await page
                .getByRole('textbox', { name: 'Raw workflow analysis JSON' })
                .fill(JSON.stringify(analysis))
            await page.getByTestId('analysis-upload-load').click()
            await expect.soft(slider).toHaveValue('0')
            await expect.soft(sourceSelect).toHaveValue('analysis-root.star')
            await expect.soft(helperRow).toBeVisible()
            await expect.soft(page).not.toHaveURL(/#/)
        })
    })

    test('full workflow JSON downloads survive display failures across analysis views', async ({
        page,
        testData,
    }) => {
        await withRole(page, 'viewer')
        const workflowID = testData['SCRIPT_ANALYSIS_WORKFLOW_ID']
        const runID = testData['SCRIPT_ANALYSIS_RUN_ID']
        const params = new URLSearchParams({
            workflow_id: workflowID,
            run_id: runID,
            tenant: 'default',
        })
        const analysisResponse = page.waitForResponse(
            '**/api/v1/script/debug?**'
        )
        await page.goto(`/script/analysis?${params}`)
        const expected = await (await analysisResponse).json()
        expect(expected.events.length).toBeGreaterThan(0)
        expect.soft(expected.script_body).toContain('analysis_main')
        await expect(page.getByTestId('analysis-layout')).toBeVisible()

        async function downloadAnalysis() {
            const menuToggle = page.getByTestId('analysis-json-menu-toggle')
            if (await menuToggle.count()) {
                await menuToggle.click()
                await expect(page.getByTestId('analysis-json-menu')).toHaveCSS(
                    'opacity',
                    '1'
                )
            }
            const link = page.getByTestId('analysis-download-json')
            await link.hover()
            const downloadTooltip = page.getByTestId('shared-tooltip').filter({
                hasText: 'Download the complete workflow analysis JSON.',
            })
            await expect.soft(downloadTooltip).toHaveCSS('opacity', '1')
            const downloading = page.waitForEvent('download')
            await link.click()
            if (await menuToggle.count()) {
                await expect
                    .soft(page.getByTestId('analysis-json-menu'))
                    .toHaveCSS('opacity', '0')
            }
            const download = await downloading
            expect
                .soft(download.suggestedFilename())
                .toBe(`workflow-analysis-${runID}.json`)
            const url = new URL(download.url())
            expect.soft(url.searchParams.get('tenant')).toBe('default')
            expect.soft(url.searchParams.get('run_id')).toBe(runID)
            const stream = await download.createReadStream()
            let text = ''
            for await (const chunk of stream) text += chunk.toString()
            const data = JSON.parse(text)
            expect.soft(data.events).toEqual(expected.events)
            expect.soft(data.script_body).toBe(expected.script_body)
            expect.soft(data.workflow_execution_info.run_id).toBe(runID)
            expect.soft(data.workflow_status).toBe(expected.workflow_status)
            return data
        }

        await test.step('healthy analysis keeps full export and pins an omitted run ID', async () => {
            await page.goto(
                `/script/analysis?workflow_id=${encodeURIComponent(workflowID)}&tenant=default`
            )
            await expect(page.getByTestId('analysis-layout')).toBeVisible()
            await downloadAnalysis()
            await expect.soft(page.getByTestId('analysis-layout')).toBeVisible()
        })

        await page.route(
            '**/api/v1/script/debug?**',
            async function failDisplayParsing(route) {
                await route.fulfill({
                    status: 200,
                    contentType: 'application/json',
                    body: 'incomplete JSON',
                })
            }
        )
        for (const view of ['timeline', 'debug', 'analysis']) {
            await test.step(`${view} downloads without parsing the failed display response`, async () => {
                await page.goto(`/script/${view}?${params}`)
                await expect(
                    page.getByTestId('analysis-load-error')
                ).toContainText('Unable to display workflow analysis')
                const data = await downloadAnalysis()
                await expect
                    .soft(page.getByTestId('analysis-load-error'))
                    .toBeVisible()
                if (view === 'analysis') {
                    await page
                        .getByRole('textbox', {
                            name: 'Raw workflow analysis JSON',
                        })
                        .fill(JSON.stringify(data))
                    await page.getByTestId('analysis-upload-load').click()
                    await expect(
                        page.getByTestId('analysis-layout')
                    ).toBeVisible()
                    await expect
                        .soft(page.getByTestId('analysis-download-json'))
                        .toHaveCount(0)
                }
            })
        }
        await page.goto(`/script/analysis?${params}`)
        await expect(page.getByTestId('analysis-load-error')).toBeVisible()
        await page.unroute('**/api/v1/script/debug?**')
        await page.getByTestId('analysis-retry').click()
        await expect(page.getByTestId('analysis-layout')).toBeVisible()
        await expect
            .soft(page.getByTestId('analysis-load-error'))
            .toHaveCount(0)
    })

    test('expired workflow history hides download recovery and permits retry', async ({
        page,
    }) => {
        await withExpectedConsoleErrors(
            page,
            async function checkExpiredHistory() {
                await page.route(
                    '**/api/v1/script/debug?**',
                    async function expiredHistory(route) {
                        await route.fulfill({
                            status: 404,
                            contentType: 'text/plain',
                            body: 'workflow not found',
                        })
                    }
                )
                await page.goto(
                    '/script/analysis?workflow_id=expired-workflow&run_id=expired-run'
                )
                const loadError = page.getByTestId('analysis-load-error')
                await expect(loadError).toContainText('workflow not found')
                await expect
                    .soft(page.getByTestId('analysis-download-json'))
                    .toHaveCount(0)
                await expect
                    .soft(loadError)
                    .not.toContainText('Try downloading')
                await expect
                    .soft(page.getByTestId('analysis-upload-panel'))
                    .toBeVisible()
                await page.unroute('**/api/v1/script/debug?**')
                await page.route(
                    '**/api/v1/script/debug?**',
                    async function failedAnalysis(route) {
                        await route.fulfill({
                            status: 500,
                            contentType: 'text/plain',
                            body: 'replay failed',
                        })
                    }
                )
                await page.getByTestId('analysis-retry').click()
                await expect(loadError).toContainText('replay failed')
                await expect
                    .soft(page.getByTestId('analysis-download-json'))
                    .toBeVisible()
                await expect.soft(loadError).toContainText('Try downloading')
            },
            {
                expectedErrors: [
                    /Failed to load resource: the server responded with a status of 404/,
                    /Failed to load resource: the server responded with a status of 500/,
                ],
            }
        )
    })

    test('workflow analysis without an ID offers JSON recovery', async ({
        page,
    }) => {
        await page.goto('/script/analysis')

        const analysisRoot = page.getByTestId('workflow-analysis-root')
        await expect(
            analysisRoot.getByRole('heading', {
                name: 'Workflow Analysis',
                exact: true,
            })
        ).toBeVisible()
        const loadError = page.getByTestId('analysis-load-error')
        await expect
            .soft(loadError)
            .toContainText('Unable to display workflow analysis')
        await expect
            .soft(loadError)
            .toContainText('workflow_id query parameter is missing.')
        await expect
            .soft(page.getByTestId('analysis-download-json'))
            .toHaveCount(0)
        await expect.soft(page.getByTestId('analysis-retry')).toHaveCount(0)
        await expect(page.getByTestId('analysis-upload-panel')).toBeVisible()
        await expect
            .soft(page.getByRole('link', { name: 'Workflows', exact: true }))
            .toHaveAttribute('href', '/indexer/workflow_runs')
    })

    test('error marker jumps to the synchronized event', async ({ page }) => {
        const analysis = await loadProductionDerivedAnalysis()
        const errorEventIndex = 3462
        const errorEvent = analysis.events[errorEventIndex]
        errorEvent.timing = {
            ...errorEvent.timing,
            failure_details: {
                message: 'Sanitized test failure',
            },
        }

        const availableSourceNames = new Set<string>([analysis.script_name])
        for (const event of analysis.events) {
            const dependencies = event.details.result?.DependencyScripts
            for (const sourceName of Object.keys(dependencies || {})) {
                availableSourceNames.add(sourceName)
            }
        }
        const expectedSourceName = buildExpectedSourceNames(
            analysis.events,
            analysis.script_name,
            availableSourceNames
        )[errorEventIndex]
        const expectedTimelineSequenceID = timelineSequenceID(errorEvent)
        expect(expectedTimelineSequenceID).toBeDefined()

        await page.route(
            '**/api/v1/script/debug?**',
            async function fulfillSanitizedAnalysis(route) {
                await route.fulfill({ json: analysis })
            }
        )
        await page.goto(
            '/script/analysis?workflow_id=sanitized-workflow&run_id=sanitized-run'
        )

        await page
            .getByRole('button', {
                name: `Jump to error event ${errorEventIndex + 1}`,
            })
            .click()

        const analysisRoot = page.getByTestId('workflow-analysis-root')
        await expect
            .poll(function readNavigationState() {
                return analysisRoot.evaluate(function readState(root) {
                    const eventSlider = root.querySelector<HTMLInputElement>(
                        '[data-testid="analysis-event-slider"]'
                    )
                    const eventDetails = root.querySelector<HTMLElement>(
                        '[data-testid="selected-event-details"]'
                    )
                    const sourceSelect = root.querySelector<HTMLSelectElement>(
                        '[data-testid="analysis-source-select"]'
                    )
                    const timeline = root.querySelector<HTMLElement>(
                        '[data-testid="workflow-timeline"]'
                    )
                    return {
                        eventIndex: eventSlider?.value,
                        eventSequenceID: eventDetails?.dataset.eventSequenceId,
                        requestedSequenceID:
                            timeline?.dataset.selectedSequenceId,
                        sourceName: sourceSelect?.value,
                        timelineSequenceID:
                            timeline?.dataset.selectedTimelineSequenceId,
                    }
                })
            })
            .toEqual({
                eventIndex: String(errorEventIndex),
                eventSequenceID: String(errorEvent.sequence_id),
                requestedSequenceID: String(errorEvent.sequence_id),
                sourceName: expectedSourceName,
                timelineSequenceID: String(expectedTimelineSequenceID),
            })
    })
})
