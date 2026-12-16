import Color from "color";

const TOKEN_HEX: Record<string, string> = {
  "yellow-5": "#F7C431",
  "midorange-5": "#FF8746",
  "pink-5": "#FD5190",
  "purple-5": "#D46AE2",
  black: "#1A1A1A",
  "midblue-5": "#6E85FC",
  "lightblue-5": "#1AA3C1",
  "green-5": "#078D79",
  success: "#22C55E",
  "greyscale-grey6": "#A0A0A0",
  "red-5": "#EF4444",
  "red-3": "#F87171",
  "green-3": "#22C55E",
  "midblue-3": "#4338CA",
};

/** v7 chroma-style `Colors` tokens — returns `color` package instances. */
export const Colors = new Proxy({} as Record<string, Color>, {
  get(_target, prop: string | symbol) {
    if (typeof prop !== "string") return Color("#6E85FC");
    return Color(TOKEN_HEX[prop] ?? "#6E85FC");
  },
});
