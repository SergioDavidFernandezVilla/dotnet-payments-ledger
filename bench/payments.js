import http from 'k6/http';
import exec from 'k6/execution';
import { check } from 'k6';

const n = Number(__ENV.COUNT);
const prefix = __ENV.PREFIX;
const duplicate = __ENV.DUPLICATE === '1';
if (!/^lab-[a-f0-9]{16}-[a-z]+-$/.test(prefix)) throw new Error('Use a synthetic lab prefix');

export const options = {
  scenarios: {payments: {executor:'shared-iterations',vus:20,iterations:n,maxDuration:'2m'}},
  thresholds: {checks:['rate==1'],http_req_failed:['rate==0'],iterations:[`count==${n}`]},
  summaryTrendStats:['med','p(95)','p(99)'],
};

export default function () {
  const id=prefix+(duplicate ? 0 : exec.scenario.iterationInTest);
  const response=http.put('http://127.0.0.1:18771/payments/'+id,
    JSON.stringify({from:'payer',to:'merchant',amountMinor:123}),
    {headers:{'Content-Type':'application/json'},tags:{name:'PUT /payments'},timeout:'10s'});
  check(response,{'expected payment response': r=>r.status===201 || (duplicate && r.status===200)});
}

export function handleSummary(data) {return {stdout:JSON.stringify(data)};}
