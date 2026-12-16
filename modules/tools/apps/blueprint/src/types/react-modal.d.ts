/**
 * Transitive dependency of @cognite/cogs.js; we import it in main.tsx for setAppElement.
 */
declare module "react-modal" {
  const ReactModal: {
    (props: Record<string, unknown>): JSX.Element;
    setAppElement: (el: HTMLElement) => void;
  };
  export default ReactModal;
}
