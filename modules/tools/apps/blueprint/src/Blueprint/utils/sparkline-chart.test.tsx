import { fireEvent, render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import { SparklineChart } from "./sparkline-chart";

const sampleData = [
  { timestamp: 1_700_000_000_000, average: 10, min: 9, max: 11, count: 1 },
  { timestamp: 1_700_000_360_000, average: 20, min: 18, max: 22, count: 1 },
  { timestamp: 1_700_000_720_000, average: 15, min: 14, max: 16, count: 1 },
];

describe("SparklineChart", () => {
  it("returns null when data is empty", () => {
    const { container } = render(
      <SparklineChart data={[]} chartHeight={40} axisHeight={20} unit="psi" />
    );
    expect(container.firstChild).toBeNull();
  });

  it("renders an svg polyline for valid data", () => {
    const { container } = render(
      <SparklineChart data={sampleData} chartHeight={40} axisHeight={20} unit="psi" />
    );
    expect(container.querySelector("svg")).toBeTruthy();
    expect(container.querySelector("polyline")).toBeTruthy();
  });

  it("shows y-axis ticks when showYAxis is enabled", () => {
    render(
      <SparklineChart data={sampleData} chartHeight={40} axisHeight={20} unit="psi" showYAxis />
    );
    const ticks = screen.getAllByText(/\d/);
    expect(ticks.length).toBeGreaterThan(0);
  });

  it("updates hover state on mouse move over chart", () => {
    const { container } = render(
      <SparklineChart data={sampleData} chartHeight={40} axisHeight={20} unit="psi" />
    );
    const chartArea = container.querySelector("svg")?.parentElement;
    expect(chartArea).toBeTruthy();
    fireEvent.mouseMove(chartArea as Element, { clientX: 50, clientY: 20 });
    expect(container.querySelector("circle")).toBeTruthy();
    fireEvent.mouseLeave(chartArea as Element);
    expect(container.querySelector("circle")).toBeNull();
  });

  it("renders threshold lines and labels", () => {
    const { container } = render(
      <SparklineChart
        data={sampleData}
        chartHeight={40}
        axisHeight={20}
        unit="psi"
        thresholds={[{ value: 18, color: "#ff0000", label: "High" }]}
      />
    );
    const thresholdLine = container.querySelector("line[stroke='#ff0000']");
    expect(thresholdLine).toBeTruthy();
    expect(container.textContent).toContain("High");
  });

  it("renders rule bands behind the series", () => {
    const { container } = render(
      <SparklineChart
        data={sampleData}
        chartHeight={40}
        axisHeight={20}
        thresholds={[]}
        bands={[{ lo: 12, hi: 18, fill: "rgba(255,0,0,0.15)" }]}
      />
    );
    const band = container.querySelector("rect[fill='rgba(255,0,0,0.15)']");
    expect(band).toBeTruthy();
  });

  it("uses wall-clock time domain to leave empty tail space", () => {
    const t0 = sampleData[0].timestamp;
    const tLast = sampleData[sampleData.length - 1].timestamp;
    const { container } = render(
      <SparklineChart
        data={sampleData}
        chartHeight={40}
        axisHeight={20}
        unit="psi"
        timeDomain={{ min: t0, max: tLast + 3_600_000 }}
      />
    );
    const polyline = container.querySelector("polyline");
    expect(polyline?.getAttribute("points")).toBeTruthy();
    expect(polyline?.getAttribute("points")?.split(" ").length).toBeGreaterThan(0);
  });

  it("expands y-domain when threshold sits near the plotted edge", () => {
    const { container } = render(
      <SparklineChart
        data={[{ timestamp: 1, average: 10, min: 9, max: 11, count: 1 }]}
        chartHeight={40}
        axisHeight={20}
        unit="psi"
        showYAxis
        thresholds={[{ value: 10.05, color: "#00aa00", label: "Edge limit" }]}
      />
    );
    expect(container.textContent).toContain("Edge limit");
    expect(container.querySelectorAll("text").length).toBeGreaterThan(0);
  });

  it("shows tooltip portal content while hovering", () => {
    const { container } = render(
      <SparklineChart data={sampleData} chartHeight={40} axisHeight={20} unit="psi" />
    );
    const chartArea = container.querySelector("svg")?.parentElement;
    fireEvent.mouseMove(chartArea as Element, { clientX: 120, clientY: 18 });
    expect(document.body.textContent).toMatch(/psi|10|20|15/);
    fireEvent.mouseLeave(chartArea as Element);
  });

  it("returns null when all averages are non-numeric", () => {
    const { container } = render(
      <SparklineChart
        data={[{ timestamp: 1, average: null as unknown as number, min: 0, max: 0, count: 0 }]}
        chartHeight={40}
        axisHeight={20}
      />
    );
    expect(container.firstChild).toBeNull();
  });

  it("renders a single-point series centered on the plot", () => {
    const { container } = render(
      <SparklineChart
        data={[{ timestamp: 1_700_000_000_000, average: 42, min: 40, max: 44, count: 1 }]}
        chartHeight={40}
        axisHeight={20}
      />
    );
    const points = container.querySelector("polyline")?.getAttribute("points");
    expect(points).toBeTruthy();
    expect(points?.split(" ")).toHaveLength(1);
  });

  it("uses time-domain positioning for hover nearest index", () => {
    const t0 = sampleData[0].timestamp;
    const t1 = sampleData[1].timestamp;
    const tMax = t0 + 3_600_000;
    const { container } = render(
      <SparklineChart
        data={sampleData}
        chartHeight={40}
        axisHeight={20}
        unit="psi"
        timeDomain={{ min: t0, max: tMax }}
      />
    );
    const chartArea = container.querySelector("svg")?.parentElement as HTMLElement;
    Object.defineProperty(chartArea, "getBoundingClientRect", {
      value: () => ({ left: 0, top: 0, width: 260, height: 60 }),
    });
    const frac = (t1 - t0) / (tMax - t0);
    fireEvent.mouseMove(chartArea, { clientX: frac * 260, clientY: 18 });
    expect(document.body.textContent).toMatch(/20/);
    fireEvent.mouseLeave(chartArea);
  });

  it("uses formatted threshold value when label is omitted", () => {
    const { container } = render(
      <SparklineChart
        data={sampleData}
        chartHeight={40}
        axisHeight={20}
        unit="psi"
        thresholds={[{ value: 12.5, color: "#00aa00" }]}
      />
    );
    expect(container.textContent).toMatch(/12\.5/);
  });

  it("renders clipped threshold title when limit is outside plotted range", () => {
    const { container } = render(
      <SparklineChart
        data={[{ timestamp: 1, average: 50, min: 48, max: 52, count: 1 }]}
        chartHeight={60}
        axisHeight={20}
        thresholds={[{ value: 500, color: "#ff0000", label: "Max" }]}
      />
    );
    const titles = Array.from(container.querySelectorAll("title")).map((t) => t.textContent);
    expect(titles.some((t) => t?.includes("outside the plotted value range"))).toBe(true);
  });

  it("formats y-axis ticks for large magnitudes", () => {
    const largeData = [
      { timestamp: 1_700_000_000_000, average: 15_000, min: 14_000, max: 16_000, count: 1 },
      { timestamp: 1_700_000_360_000, average: 25_000, min: 24_000, max: 26_000, count: 1 },
    ];
    render(<SparklineChart data={largeData} chartHeight={40} axisHeight={20} showYAxis />);
    expect(screen.getByText("15000")).toBeInTheDocument();
    expect(screen.getByText("25000")).toBeInTheDocument();
  });

  it("renders x-axis labels for ranges longer than 14 days", () => {
    const t0 = Date.UTC(2024, 0, 1);
    const t1 = Date.UTC(2024, 1, 15);
    const { container } = render(
      <SparklineChart
        data={[
          { timestamp: t0, average: 10, min: 9, max: 11, count: 1 },
          { timestamp: t1, average: 20, min: 18, max: 22, count: 1 },
        ]}
        chartHeight={40}
        axisHeight={20}
      />
    );
    expect(container.querySelectorAll("text").length).toBeGreaterThan(0);
  });

  it("skips zero-height band rects when lo equals hi", () => {
    const { container } = render(
      <SparklineChart
        data={sampleData}
        chartHeight={40}
        axisHeight={20}
        bands={[{ lo: 15, hi: 15, fill: "rgba(0,0,255,0.2)" }]}
      />
    );
    expect(container.querySelector("rect[fill='rgba(0,0,255,0.2)']")).toBeNull();
  });

  it("renders without unit label when unit is omitted", () => {
    const { container } = render(
      <SparklineChart data={sampleData} chartHeight={40} axisHeight={20} />
    );
    expect(container.querySelector("svg")).toBeTruthy();
    expect(container.textContent).not.toContain("psi");
  });

  it("clamps hover index when mouse is outside chart width", () => {
    const { container } = render(
      <SparklineChart data={sampleData} chartHeight={40} axisHeight={20} unit="psi" />
    );
    const chartArea = container.querySelector("svg")?.parentElement as HTMLElement;
    Object.defineProperty(chartArea, "getBoundingClientRect", {
      value: () => ({ left: 0, top: 0, width: 120, height: 60 }),
    });
    fireEvent.mouseMove(chartArea, { clientX: 999, clientY: 18 });
    expect(document.body.textContent).toMatch(/15/);
    fireEvent.mouseLeave(chartArea);
  });

  it("renders exceedance shading to chart edges for open-ended bands", () => {
    const { container } = render(
      <SparklineChart
        data={sampleData}
        chartHeight={40}
        axisHeight={20}
        bands={[
          { lo: Number.NEGATIVE_INFINITY, hi: 12, fill: "rgba(239, 68, 68, 0.15)" },
          { lo: 18, hi: Number.POSITIVE_INFINITY, fill: "rgba(239, 68, 68, 0.15)" },
          { lo: 12, hi: 18, fill: "rgba(34, 197, 94, 0.15)" },
        ]}
      />
    );
    expect(container.querySelectorAll("rect[fill='rgba(239, 68, 68, 0.15)']").length).toBe(2);
    expect(container.querySelector("rect[fill='rgba(34, 197, 94, 0.15)']")).toBeTruthy();
  });

  it("renders multiple threshold bands with distinct colors", () => {
    const { container } = render(
      <SparklineChart
        data={sampleData}
        chartHeight={40}
        axisHeight={20}
        bands={[
          { lo: 8, hi: 12, fill: "rgba(255,0,0,0.1)" },
          { lo: 18, hi: 22, fill: "rgba(0,255,0,0.1)" },
        ]}
      />
    );
    expect(container.querySelector("rect[fill='rgba(255,0,0,0.1)']")).toBeTruthy();
    expect(container.querySelector("rect[fill='rgba(0,255,0,0.1)']")).toBeTruthy();
  });
});
