"""Recomputes the headline numbers in the report from the raw outputs, independently of exhibits.py.

Run from the repository root: python analysis/audit.py /path/to/georisk_data
"""
import pandas as pd, numpy as np, glob, json
import sys
DATA = sys.argv[1] if len(sys.argv) > 1 else "data"
P = pd.read_parquet(DATA + '/panel/county_disaster_panel')
S = pd.read_parquet(DATA + '/stage2_outputs/county_disaster_scored')
for c in ['state_fips','county_fips']:
    P[c]=P[c].astype(str); S[c]=S[c].astype(str)
S['state_fips']=S.state_fips.str.zfill(2); S['county_fips']=S.county_fips.str.zfill(5)
out={}
out['panel_cases']=len(P); out['declared']=int(P.declared.sum()); out['disasters']=int(P[P.declared].disaster_number.nunique())
out['dmg_all']=P.damage_total_usd.sum()/1e9
out['dmg_undecl']=P.loc[~P.declared,'damage_total_usd'].sum()/1e9
terr=P.state_fips.isin(['72','78'])
bio=P.incident_type.fillna('')=='Biological'
q=P[(P.damage_total_usd>0)&~terr&~bio]
out['dmg_excl_terr']=q.damage_total_usd.sum()/1e9
out['und_excl_terr']=q.loc[~q.declared,'damage_total_usd'].sum()/1e9
out['und_share_all']=out['dmg_undecl']/out['dmg_all']
out['und_share_excl']=out['und_excl_terr']/out['dmg_excl_terr']
out['grants_declared']=P.loc[P.declared,'federal_grants_usd'].sum()/1e9
out['counties_declared']=int(P[P.declared].county_fips.nunique())
# territories damage
out['terr_dmg']=P.loc[terr,'damage_total_usd'].sum()/1e9
# coverage of PA by cases with damage
d=P[P.declared]
nodmg=d.damage_total_usd.fillna(0)<=0
out['decl_nodmg_share']=nodmg.mean(); out['pa_in_nodmg_share']=d.loc[nodmg,'aid_total_usd'].sum()/d.aid_total_usd.sum()
# hurricanes small
m=d[d.months_observed>=36].copy()
m['h']=m.fema_hazard
print(m.fema_hazard.value_counts())
def share(g,k): return g[f'aid_{k}m_usd'].sum()/g.aid_total_usd.sum()
for h,g in m.groupby('fema_hazard'):
    if g.aid_total_usd.sum()>0: print('lag',h,len(g),round(share(g,12),3),round(share(g,24),3),round(share(g,36),3))
sm=m[(m.damage_total_usd>0)&(m.damage_total_usd<10e6)]
for h,g in sm.groupby('fema_hazard'):
    if g.aid_total_usd.sum()>0: print('small',h,len(g),round(share(g,24),3))
print('mature total', len(m[m.aid_total_usd>0]))
print(d.groupby('fema_hazard').days_to_declaration.median())
# size bands in scored
S['band']=pd.cut(S.damage_total_usd,[0,1e6,1e7,1e8,1e9,1e13],right=False,labels=['<1M','1-10M','10-100M','100M-1B','>1B'])
S['fdr']=S.grants_usd/S.damage_total_usd
gulf=S.state_fips.isin(['48','22','28','01','12'])
for b,g in S.groupby('band',observed=True):
    print('band',b,len(g),round(g.fdr.median(),4),round(g.fdr.quantile(.25),4),round(g.fdr.quantile(.75),4), round(g.damage_total_usd.sum()/S.damage_total_usd.sum(),4))
out['gulf_pooled']=S[gulf].grants_usd.sum()/S[gulf].damage_total_usd.sum(); out['rest_pooled']=S[~gulf].grants_usd.sum()/S[~gulf].damage_total_usd.sum()
out['gulf_dmg_share']=S[gulf].damage_total_usd.sum()/S.damage_total_usd.sum()
out['scored']=len(S); out['scored_grants']=S.grants_usd.sum()/1e9; out['scored_exp']=S.expected_grants_usd.sum()/1e9
out['exp_ratio']=S.grants_usd.sum()/S.expected_grants_usd.sum()
b=S[S.band=='>1B']; out['b1_n']=len(b); out['b1_grants']=b.grants_usd.sum()/1e9; out['b1_dmg']=b.damage_total_usd.sum()/1e9
print(S.columns.tolist()); print(S.fema_hazard.value_counts())
t=pd.read_csv(glob.glob(DATA + '/stage2_outputs/top20_underfunded_counties/*.csv')[0]); print(t.columns.tolist()); print(t.to_string())
for k,v in out.items(): print(k, v)
