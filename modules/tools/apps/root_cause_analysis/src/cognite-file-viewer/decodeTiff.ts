import UTIF from 'utif';

export interface DecodedTiffPage {
  dataUrl: string;
  width: number;
  height: number;
}

/** Decode the first page of a TIFF blob to a PNG data URL for browser display. */
export function decodeTiffFirstPage(blob: Blob): Promise<DecodedTiffPage> {
  return blob.arrayBuffer().then((buffer) => {
    const ifds = UTIF.decode(buffer);
    if (ifds.length === 0) {
      throw new Error('TIFF file contains no pages');
    }

    const page = ifds[0];
    UTIF.decodeImage(buffer, page);
    const rgba = UTIF.toRGBA8(page);

    const canvas = document.createElement('canvas');
    canvas.width = page.width;
    canvas.height = page.height;
    const ctx = canvas.getContext('2d');
    if (!ctx) {
      throw new Error('Canvas is not available');
    }

    const imageData = ctx.createImageData(page.width, page.height);
    imageData.data.set(rgba);
    ctx.putImageData(imageData, 0, 0);

    return {
      dataUrl: canvas.toDataURL('image/png'),
      width: page.width,
      height: page.height,
    };
  });
}
