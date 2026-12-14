import { Dropdown, Menu } from "@cognite/cogs.js";
import type { Asset, CogniteClient } from "@cognite/sdk";
import debounce from "lodash/debounce";
import { createRef, useCallback, useEffect, useState } from "react";

type ListToolPopupAssetProps = {
  asset?: Asset;
  text?: string;
  onAssetChange: (nextAsset?: Asset) => void;
  onTextChange: (nextString: string) => void;
  canChangeAsset?: boolean;
  client: CogniteClient;
};

export const ListToolPopupAsset = ({
  asset,
  text,
  onAssetChange,
  onTextChange,
  canChangeAsset,
  client,
}: ListToolPopupAssetProps) => {
  const inputRef = createRef<HTMLInputElement>();
  const [isDropdownOpen, setDropdownOpen] = useState(false);
  const [value, setValue] = useState(asset?.name || text);
  const [options, setOptions] = useState<Asset[]>([]);

  useEffect(() => {
    setValue(asset?.name || text);
  }, [asset, text]);

  const onConfirm = (asset?: Asset) => {
    inputRef.current?.blur();
    setDropdownOpen(false);
    if (asset) {
      setValue(asset.name);
      onAssetChange(asset);
    } else if (value) {
      onTextChange(value);
    }
  };
  const loadOptions = (input: string) => {
    if (!input) {
      setOptions([]);
      return;
    }
    client.assets
      .search({
        search: {
          query: input,
        },
      })
      .then((assets) => {
        setOptions(assets);
        setDropdownOpen(true);
      });
  };

  const debouncedLoadOptions = useCallback(debounce(loadOptions, 1000), []);

  if (asset) {
    return (
      <button
        type="button"
        onKeyDown={(e) => {
          if (e.key === "Enter" && canChangeAsset) {
            onAssetChange(undefined);
          }
        }}
        tabIndex={canChangeAsset ? 0 : -1}
        className="list-item__text"
        style={{
          fontStyle: canChangeAsset ? "italic" : "normal",
          cursor: canChangeAsset ? "pointer" : "default",
          border: "none",
          background: "none",
          padding: 0,
          font: "inherit",
          textAlign: "inherit",
          width: "100%",
        }}
        onClick={() => {
          if (canChangeAsset) {
            onAssetChange(undefined);
          }
        }}
      >
        {value}
      </button>
    );
  }

  const assetResultsDropdown = options.length > 0 && (
    <Menu>
      {options.map((asset) => (
        <Menu.Item
          key={asset.id}
          onClick={() => {
            onConfirm(asset);
          }}
        >
          {asset.name}
        </Menu.Item>
      ))}
    </Menu>
  );

  return (
    <Dropdown visible={isDropdownOpen} content={assetResultsDropdown}>
      <span>
        <label htmlFor="list-tool-asset-tag" className="sr-only">
          Asset tag
        </label>
        <input
          ref={inputRef}
          id="list-tool-asset-tag"
          className="list-item__text"
          value={value}
          placeholder="Unknown tag"
          style={{
            fontStyle: canChangeAsset ? "italic" : "normal",
          }}
          onBlur={() => {
            setTimeout(() => {
              setDropdownOpen(false);
            }, 500);
          }}
          onChange={(e) => {
            e.stopPropagation();
            setValue(e.target.value);
            debouncedLoadOptions(e.target.value);
          }}
          onKeyDown={(e) => {
            e.stopPropagation();
          }}
          onKeyUp={(e) => {
            if (e.key === "Enter") {
              onConfirm();
            }
          }}
        />
      </span>
    </Dropdown>
  );
};
