import { afterEach, beforeAll, describe, expect, it, vi } from "vitest"
import { cleanup, fireEvent, render, screen } from "@testing-library/react"
import Lightcurve from "@/components/Lightcurve"

vi.mock("@/lib/api", () => ({ fetchVillarFit: () => new Promise(() => {}) }))

beforeAll(() => {
  globalThis.ResizeObserver ??= class {
    observe() {}
    unobserve() {}
    disconnect() {}
  }
})

afterEach(cleanup)

describe("Lightcurve", () => {
  it("clips each plot to its own plot area", () => {
    const data = {
      objectId: "ZTF26aaaaaaa",
      prv_candidates: [{ jd: 2460000.5, magpsf: 18, sigmapsf: 0.05, band: "r" }],
    }
    const { container } = render(
      <>
        <Lightcurve data={data} />
        <Lightcurve data={data} />
      </>,
    )

    const ids = [...container.querySelectorAll("clipPath")].map((c) => c.id)
    expect(ids).toHaveLength(2)
    expect(new Set(ids).size).toBe(2)
    for (const g of container.querySelectorAll("g[clip-path]")) {
      const id = g.getAttribute("clip-path")?.match(/^url\(#(.+)\)$/)?.[1]
      expect(g.closest("svg")?.querySelector(`clipPath[id="${id}"]`)).not.toBeNull()
    }
  })

  it("draws the points of stacks hollow, also if there are no others", () => {
    const point = { jd: 2461300.5, magpsf: 26, sigmapsf: 0.1, snr_psf: 11, diffmaglim: 27, band: "F129", cadence: 604800 }
    const data = {
      objectId: "ROMAN-1",
      prv_candidates: [],
      fp_hists: [],
      stack_candidates: [point],
      stack_fp_hists: [{ jd: 2461293.5, diffmaglim: 27, band: "F129", cadence: 604800 }],
    }
    const { container } = render(<Lightcurve data={data} />)
    const hollow = () => container.querySelectorAll('g[clip-path] [fill="none"]')
    expect([...hollow()].map((mark) => mark.tagName)).toEqual(["circle", "polygon"])

    fireEvent.mouseEnter(hollow()[0].previousElementSibling!)
    expect(screen.getByText("7-day stack")).toBeTruthy()

    fireEvent.click(screen.getByLabelText("Stacks"))
    expect(hollow()).toHaveLength(0)
  })

  it("offers no choice of stacks without any", () => {
    render(<Lightcurve data={{ objectId: "ZTF26aaaaaaa", prv_candidates: [] }} />)
    expect(screen.queryByLabelText("Stacks")).toBeNull()
  })
})
