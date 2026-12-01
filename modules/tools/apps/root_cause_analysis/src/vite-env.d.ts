/// <reference types="vite/client" />

declare module '*.svg' {
  const src: string;
  export default src;
}

declare module 'utif' {
  interface TiffIfd {
    width: number;
    height: number;
  }

  const UTIF: {
    decode: (buffer: ArrayBuffer) => TiffIfd[];
    decodeImage: (buffer: ArrayBuffer, ifd: TiffIfd) => void;
    toRGBA8: (ifd: TiffIfd) => Uint8Array;
  };

  export default UTIF;
}
