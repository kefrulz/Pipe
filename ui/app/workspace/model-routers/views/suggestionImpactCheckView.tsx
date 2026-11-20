import { Alert, AlertDescription } from "@/components/ui/alert";
import { Button } from "@/components/ui/button";
import { Progress } from "@/components/ui/progress";
import { getLocale } from "@/lib/i18n";
import { getErrorMessage } from "@/lib/store";
import {
	useCancelComplexityImpactCheckMutation,
	useGetComplexityImpactCheckQuery,
	useStartComplexityImpactCheckMutation,
} from "@/lib/store/apis/governanceApi";
import { cn } from "@/lib/utils";
import { ArrowLeft, LoaderCircle, TriangleAlert } from "lucide-react";
import { parseAsString, useQueryState } from "nuqs";
import { useEffect, useState } from "react";
import { useTranslation } from "react-i18next";
import { toast } from "sonner";
import { ImpactReport, ImpactSection } from "./suggestionImpactView";
import { impactCheckDraft, impactCheckEnded, impactCheckProgress, StagedSuggestion } from "./suggestions.utils";

// How often a running check is read.
const CHECK_POLL_MS = 2000;

// The check on screen is kept in the URL, so its outcome is there again when
// the tab or the page is left and opened again.
export const impactCheckParser = parseAsString;

// useImpactCheckStart starts a decision-model router's impact check of the
// staged draft and puts it in the URL; it reports whether the check started.
export function useImpactCheckStart(routerId: string, staged: StagedSuggestion[]) {
	const { t } = useTranslation("models", { keyPrefix: "routing.complexityUi.suggestions.impactCheck" });
	const [, setCheckId] = useQueryState("check", impactCheckParser);
	const [startCheck, { isLoading }] = useStartComplexityImpactCheckMutation();
	const start = async (maxRequests: number): Promise<boolean> => {
		const draft = impactCheckDraft(staged);
		try {
			const { check_id } = await startCheck({
				routerId,
				examples: draft.examples,
				signals: draft.signals,
				suggestionIds: draft.suggestionIds,
				maxRequests,
				draftKey: draft.key,
			}).unwrap();
			await setCheckId(check_id);
			return true;
		} catch (err) {
			toast.error(t("startFailed", { error: getErrorMessage(err) }), { position: "top-right" });
			return false;
		}
	};
	return { start, starting: isLoading };
}

interface Props {
	routerId: string;
	// The staged suggestions, to tell whether the check is of the draft as it
	// stands now.
	staged: StagedSuggestion[];
	tierLabel: (tier: string) => string;
	onBack: () => void;
}

// SuggestionImpactCheckView is a decision-model router's impact review. Its
// decision model is asked about the window's requests (all of them, or a
// sample) with the router's guidance as it is and with the draft added, in a
// job that reports its progress and can be cancelled; once it ends, the
// report reads as a semantic router's replay does, with the staged
// suggestions' own requests and what the check cost.
export default function SuggestionImpactCheckView({ routerId, staged, tierLabel, onBack }: Props) {
	const { t } = useTranslation("models", { keyPrefix: "routing.complexityUi.suggestions.impactCheck" });
	const { t: tImpact } = useTranslation("models", { keyPrefix: "routing.complexityUi.suggestions.impact" });
	const [checkId] = useQueryState("check", impactCheckParser);
	const { start, starting } = useImpactCheckStart(routerId, staged);
	// Read every few seconds until the check ends; reading it again then
	// changes nothing.
	const [polling, setPolling] = useState(true);
	const {
		currentData: check,
		error,
		refetch,
	} = useGetComplexityImpactCheckQuery(
		{ routerId, checkId: checkId ?? "" },
		{ skip: !checkId, pollingInterval: polling ? CHECK_POLL_MS : 0, skipPollingIfUnfocused: true, refetchOnMountOrArgChange: true },
	);
	const ended = impactCheckEnded(check);
	useEffect(() => setPolling(!ended), [ended]);
	const [cancelCheck, { isLoading: cancelling }] = useCancelComplexityImpactCheckMutation();
	const number = (value: number) => new Intl.NumberFormat(getLocale()).format(value);
	const money = (value: number) =>
		new Intl.NumberFormat(getLocale(), { style: "currency", currency: "USD", maximumFractionDigits: value < 1 ? 4 : 2 }).format(value);
	const draftChanged = Boolean(check?.draft_key) && check?.draft_key !== impactCheckDraft(staged).key;
	const againSize = check?.max_requests ?? 0;
	const checkAgain = (
		<Button
			type="button"
			variant="outline"
			size="sm"
			disabled={starting}
			onClick={() => void start(againSize)}
			data-testid="complexity-suggestions-impact-check-again"
		>
			{starting && <LoaderCircle className="size-3.5 animate-spin" />}
			{t("checkAgain")}
		</Button>
	);

	return (
		<div className="space-y-4" data-testid="complexity-suggestions-impact">
			<button
				type="button"
				onClick={onBack}
				className="text-muted-foreground hover:text-foreground inline-flex items-center gap-1 text-sm"
				data-testid="complexity-suggestions-impact-back"
			>
				<ArrowLeft className="size-3.5" />
				{tImpact("back")}
			</button>

			{!checkId ? (
				<section className="text-muted-foreground rounded-sm border p-6 text-sm" data-testid="complexity-suggestions-impact-check-none">
					{t("none")}
				</section>
			) : error ? (
				<section className="space-y-2 rounded-sm border p-6 text-sm" data-testid="complexity-suggestions-impact-error">
					<p>{t("readFailed", { error: getErrorMessage(error) })}</p>
					<Button type="button" variant="outline" size="sm" onClick={() => void refetch()}>
						{tImpact("retry")}
					</Button>
				</section>
			) : !check ? (
				<section
					className="text-muted-foreground flex items-center gap-2 rounded-sm border p-6 text-sm"
					data-testid="complexity-suggestions-impact-check-loading"
				>
					<LoaderCircle className="size-4 animate-spin" />
					{t("loading")}
				</section>
			) : !ended ? (
				<section className="space-y-3 rounded-sm border p-5" data-testid="complexity-suggestions-impact-check-running">
					<div className="flex items-start justify-between gap-3">
						<div className="space-y-1">
							<p className="text-sm font-medium">
								{check.status === "queued"
									? t("queued")
									: check.stage === "asking"
										? t("asking", { asked: number(check.asked), toAsk: number(check.to_ask) })
										: check.stage === "pricing"
											? t("pricing")
											: t("reading")}
							</p>
							<p className="text-muted-foreground text-xs">
								{check.max_requests > 0 ? t("scopeSample", { n: number(check.max_requests) }) : t("scopeAll")}
								{check.cost > 0 && <> · {t("costSoFar", { amount: money(check.cost) })}</>}
							</p>
						</div>
						<Button
							type="button"
							variant="outline"
							size="sm"
							disabled={cancelling}
							onClick={() =>
								void cancelCheck({ routerId, checkId: check.id })
									.unwrap()
									.catch((err) => toast.error(t("cancelFailed", { error: getErrorMessage(err) }), { position: "top-right" }))
							}
							data-testid="complexity-suggestions-impact-check-cancel"
						>
							{t("cancel")}
						</Button>
					</div>
					<Progress value={impactCheckProgress(check)} />
					<p className="text-muted-foreground text-xs leading-relaxed">{t("runningNote")}</p>
				</section>
			) : check.status === "cancelled" || check.status === "failed" ? (
				<section className="space-y-3 rounded-sm border p-5 text-sm" data-testid={`complexity-suggestions-impact-check-${check.status}`}>
					<p>
						{check.status === "cancelled"
							? t("cancelled", { asked: number(check.asked), toAsk: number(check.to_ask), amount: money(check.cost) })
							: t("failed", { error: check.error || t("unknownError") })}
					</p>
					{checkAgain}
				</section>
			) : check.report ? (
				<>
					{draftChanged && (
						<Alert variant="warning" data-testid="complexity-suggestions-impact-check-stale">
							<TriangleAlert className="h-4 w-4" />
							<AlertDescription className="flex flex-wrap items-center justify-between gap-2">
								<span>{t("draftChanged")}</span>
								{checkAgain}
							</AlertDescription>
						</Alert>
					)}
					<ImpactReport
						data={check.report}
						tierLabel={tierLabel}
						source={(days) =>
							check.report && check.report.total > check.report.requests
								? t("sourceSampled", { count: days, requests: number(check.report.requests), total: number(check.report.total) })
								: t("source", { count: days, requests: number(check.report?.requests ?? 0) })
						}
						caveat={t("caveat")}
						note={
							<>
								<p className="text-muted-foreground text-xs" data-testid="complexity-suggestions-impact-check-cost">
									{t("checkCost", { amount: money(check.report.test_cost) })}
								</p>
								{check.report.unanswered ? (
									<p className="text-muted-foreground text-xs" data-testid="complexity-suggestions-impact-check-unanswered">
										{t("unanswered", { count: check.report.unanswered, formatted: number(check.report.unanswered) })}
									</p>
								) : null}
							</>
						}
					/>
					<ImpactSection title={t("focusTitle")} count={check.report.focus.length} testId="complexity-suggestions-impact-focus">
						{check.report.focus.length === 0 ? (
							<p className="text-muted-foreground text-sm">{t("focusNone")}</p>
						) : (
							<div className="space-y-2">
								<p className="text-muted-foreground text-xs leading-relaxed">{t("focusDescription")}</p>
								<div className="rounded-sm border">
									<div className="text-muted-foreground grid grid-cols-[minmax(0,2fr)_7rem_7rem] gap-3 border-b px-3 py-2 text-xs font-medium">
										<span>{tImpact("columnRequest")}</span>
										<span>{tImpact("columnLive")}</span>
										<span>{tImpact("columnDraft")}</span>
									</div>
									{check.report.focus.map((request) => (
										<div
											key={request.log_id}
											className="grid grid-cols-[minmax(0,2fr)_7rem_7rem] gap-3 border-b px-3 py-2 text-sm last:border-b-0"
										>
											<span className={cn("min-w-0 truncate", !request.text && "text-muted-foreground italic")}>
												{request.text || tImpact("textHidden")}
											</span>
											<span>{request.current.tier ? tierLabel(request.current.tier) : t("noTier")}</span>
											<span className={cn(request.changed && "font-medium")}>
												{request.with_examples.tier ? tierLabel(request.with_examples.tier) : t("noTier")}
											</span>
										</div>
									))}
								</div>
							</div>
						)}
					</ImpactSection>
					<div>{checkAgain}</div>
				</>
			) : null}
		</div>
	);
}