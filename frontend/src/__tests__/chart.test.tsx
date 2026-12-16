import { render, screen } from "@testing-library/react";
import { ResultChart, toObjects } from "../components/Chart";

describe("ResultChart", () => {
  it("renders a KPI value", () => {
    render(<ResultChart result={{ columns: ["revenue"], rows: [[12345.5]] }} type="kpi" y={["revenue"]} />);
    expect(screen.getByText("12,345.5")).toBeInTheDocument();
  });
  it("shows query errors", () => {
    render(<ResultChart result={{ columns: [], rows: [], error: "Catalog Error" }} type="bar" />);
    expect(screen.getByText("Catalog Error")).toBeInTheDocument();
  });
  it("shows an empty state", () => {
    render(<ResultChart result={{ columns: ["a"], rows: [] }} type="line" />);
    expect(screen.getByText("No rows yet")).toBeInTheDocument();
  });
  it("renders tables", () => {
    render(<ResultChart result={{ columns: ["name", "n"], rows: [["x", 1]] }} type="table" />);
    expect(screen.getByText("x")).toBeInTheDocument();
  });
  it("converts rows to objects", () => {
    expect(toObjects({ columns: ["a", "b"], rows: [[1, 2]] })).toEqual([{ a: 1, b: 2 }]);
  });
});
