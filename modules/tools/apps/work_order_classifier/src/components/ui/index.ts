/**
 * Shared UI Components
 *
 * Stateless, reusable UI primitives that can be used across all features.
 * Components that exist in @cognite/aura are re-exported from there directly.
 * Components not yet in aura (AlertDialog, ScrollArea) keep their Radix/shadcn wrapper.
 *
 * @example
 * import { Button, Badge, Input, Select } from '@/components/ui';
 */

// ── Available in @cognite/aura — re-export directly ─────────────────────────
export {
	AlertButton,
	Badge,
	Button,
	ButtonGroup,
	buttonVariants,
	Collapsible,
	CollapsibleContent,
	CollapsibleTrigger,
	DropdownMenu,
	DropdownMenuCheckboxItem,
	DropdownMenuContent,
	DropdownMenuTrigger,
	HelperText,
	Input,
	Loader,
	Select,
	SelectContent,
	SelectItem,
	SelectTrigger,
	SelectValue,
	Separator,
	Textarea,
} from "@cognite/aura/components";
// ── Not in @cognite/aura — keep Radix/shadcn wrappers ───────────────────────
export {
	AlertDialog,
	AlertDialogAction,
	AlertDialogCancel,
	AlertDialogContent,
	AlertDialogDescription,
	AlertDialogFooter,
	AlertDialogHeader,
	AlertDialogTitle,
	AlertDialogTrigger,
} from "./alert-dialog";
export { ScrollArea } from "./scroll-area";
