import {defineRpc} from "@getpaseo/plugin";
import {z} from "zod";

const instant=z.number().nullable();
export const trackerTiming=z.object({created:instant,latest:instant,status:z.string()});
export const pullTiming=z.object({opened:instant,closed:instant,merged:instant,observed:z.number(),state:z.string()});
const interval=z.object({phase:z.string(),stage:z.string(),start:z.number(),end:z.number()});
const observation=z.object({environment:z.literal("staging"),revision:z.string(),target:z.string(),observed:z.number()});
const calibration=z.object({asOf:z.number(),holdout:z.number(),issued:z.number(),scored:z.number(),typicalHits:z.number(),
  upperHits:z.number(),meanAbsoluteError:instant,prospective:z.number(),prospectiveTypical:z.number(),prospectiveUpper:z.number()});
const prediction=z.object({endpoint:z.string(),subject:z.string(),cohort:z.string(),state:z.string(),start:z.number(),
  made:instant,typical:instant,upper:instant,actual:instant,sample:z.number(),finishes:z.number(),otherEnds:z.number(),
  unresolved:z.number(),note:z.string().nullable(),calibration:calibration.nullish()});
export const delivery=z.object({
  forecast:z.object({entries:z.array(prediction),notes:z.array(z.string())}).optional(),
  state:z.string(),start:instant,end:instant,latest:instant,through:instant,elapsed:instant,workStart:instant,workSeconds:instant,
  phases:z.array(z.object({name:z.string(),seconds:z.number()})),
  attempts:z.array(z.object({ref:z.string(),run:z.string(),attempt:z.number(),state:z.string(),start:instant,end:instant,
    latest:instant,intervals:z.array(interval),deployments:z.array(observation)})),
  pulls:z.array(z.object({url:z.string(),state:z.string(),start:instant,end:instant,through:instant,issues:z.array(z.string())})),
  rollouts:z.array(z.object({environment:z.string(),app:z.string(),revision:z.string(),repository:z.string(),
    source:z.string(),observed:z.number(),started:instant,completed:instant,seconds:instant,links:z.array(z.string()),
    attempts:z.array(z.object({run:z.string(),attempt:z.number()}))})).optional(),
  holds:z.array(z.object({ref:z.string(),start:z.number(),end:z.number()})),items:z.array(z.string()),warnings:z.array(z.string()),
});
export const orderUpDelivery=defineRpc({name:"order-up.delivery",input:z.object({plan:z.string().max(100),key:z.string().max(160),
  kind:z.enum(["item","stream","plan","inbox"])}), output:delivery});
export type Delivery = z.infer<typeof delivery>;
