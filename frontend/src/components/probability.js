import {el} from '../dom.js';
import {segments} from '../custody-state.js';
import {ratio} from '../forms.js';

export function probability(votes,total) {
  return el('div',{class:'votes'},Object.entries(votes).flatMap(([key,value])=>
    [el('span',{},segments[key]),el('meter',{min:'0',max:'1',value:value/total,'aria-label':segments[key]}),
      el('code',{},value+'/'+total+' · '+ratio(value/total))]));
}
