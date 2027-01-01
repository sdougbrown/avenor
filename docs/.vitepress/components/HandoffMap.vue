<template>
  <figure class="handoff" aria-labelledby="handoff">
    <div class="map">
      <svg class="route desktop" viewBox="0 0 1140 270" role="img" aria-label="Selected run starts on three poo issues. The coordinator started assessment, planning and execution. The relief session started the reviews and fixes shown.">
        <defs>
          <g id="interchange" class="station">
            <rect x="-13" y="-35" width="26" height="70" rx="13"/>
            <path stroke="none" fill="currentColor" d="M-5 -22a5 5 0 1 0 10 0a5 5 0 1 0-10 0M-5 0a5 5 0 1 0 10 0a5 5 0 1 0-10 0M-5 22a5 5 0 1 0 10 0a5 5 0 1 0-10 0"/>
          </g>
          <g id="stops" class="station">
            <circle cx="231" r="10"/>
            <circle cx="334" r="10"/>
            <circle cx="437" r="10"/>
            <circle cx="806" r="10"/>
            <circle cx="911" r="10"/>
          </g>
        </defs>
        <g class="tracks">
          <path stroke="var(--store)" d="M-1800 122H98q21 0 36-15l26-26q15-15 36-15h274q21 0 36 15l26 26q15 15 36 15h107q21 0 36-15l26-26q15-15 36-15h197"/>
          <path stroke="var(--workspace)" d="M-1800 144H970"/>
          <path stroke="var(--hibernation)" d="M-1800 166H98q21 0 36 15l26 26q15 15 36 15h274q21 0 36-15l26-26q15-15 36-15h107q21 0 36 15l26 26q15 15 36 15h197"/>
        </g>
        <use href="#interchange" x="58" y="144"/>
        <use href="#interchange" x="620" y="144"/>
        <use href="#stops" y="66"/>
        <use href="#stops" y="144"/>
        <use href="#stops" y="222"/>
        <text class="transfer" x="58" y="90">Coordinator</text>
        <text class="transfer" x="620" y="90">Relief session</text>
        <text x="231" y="40">Assess</text>
        <text x="334" y="40">Draft</text>
        <text x="437" y="40">Build</text>
        <text x="806" y="40">Review</text>
        <text x="911" y="40">Fix</text>
        <text x="988" y="63" class="issue">#865</text>
        <text x="988" y="84" class="desc">Session store</text>
        <text x="988" y="141" class="issue">#866</text>
        <text x="988" y="162" class="desc">Workspaces</text>
        <text x="988" y="219" class="issue">#867</text>
        <text x="988" y="240" class="desc">Hibernation</text>
      </svg>
      <svg class="route mobile" viewBox="0 0 345 196" role="img" aria-label="The first coordinator started work on poo issues 865, 866 and 867. A relief session took over all three.">
        <defs>
          <g id="join" class="station">
            <rect x="-8" y="-23" width="16" height="46" rx="8"/>
            <g fill="currentColor" stroke="none">
              <circle cy="-14" r="3.3"/>
              <circle r="3.3"/>
              <circle cy="14" r="3.3"/>
            </g>
          </g>
          <g id="pair" class="station">
            <circle cx="109" r="6.5"/>
            <circle cx="149" r="6.5"/>
            <circle cx="277" r="6.5"/>
          </g>
        </defs>
        <g class="tracks">
          <path stroke="var(--store)" d="M-800 87H54q9 0 16-7l14-14q7-7 16-7h56q9 0 16 7l14 14q7 7 16 7h25q9 0 16-7l14-14q7-7 16-7h23"/>
          <path stroke="var(--workspace)" d="M-800 101H296"/>
          <path stroke="var(--hibernation)" d="M-800 115H54q9 0 16 7l14 14q7 7 16 7h56q9 0 16-7l14-14q7-7 16-7h25q9 0 16 7l14 14q7 7 16 7h23"/>
        </g>
        <use href="#join" x="40" y="101"/>
        <use href="#join" x="214" y="101"/>
        <use href="#pair" y="59"/>
        <use href="#pair" y="101"/>
        <use href="#pair" y="143"/>
        <text class="transfer" x="40" y="36">Coordinator</text>
        <text class="transfer" x="214" y="36">Relief session</text>
        <text x="109" y="174">Draft</text>
        <text x="154" y="174">Build</text>
        <text x="277" y="174">Review</text>
        <text class="issue" x="305" y="64">#865</text>
        <text class="issue" x="305" y="106">#866</text>
        <text class="issue" x="305" y="148">#867</text>
      </svg>
    </div>
    <figcaption class="home-width">
      <div class="story">
        <slot />
      </div>
      <details>
        <summary>See run starts and decisions</summary>
        <table>
          <caption>Selected run starts on December 31, 2026 (EST). The relief session started the reviews and fixes below. For #865 these were the second round.</caption>
          <thead><tr><th scope="col">Run</th><th scope="col">#865</th><th scope="col">#866</th><th scope="col">#867</th></tr></thead>
          <tbody>
            <tr><th scope="row">Assess</th><td>01:23:03</td><td>01:23:03</td><td>01:23:03</td></tr>
            <tr><th scope="row">Draft</th><td>01:27:16</td><td>01:31:41</td><td>01:29:50</td></tr>
            <tr><th scope="row">Build</th><td>01:45:37</td><td>01:49:08</td><td>01:48:26</td></tr>
            <tr><th scope="row">Review</th><td>02:23:02</td><td>02:23:01</td><td>02:23:01</td></tr>
            <tr><th scope="row">Fix</th><td>02:25:27</td><td>02:25:27</td><td>02:25:27</td></tr>
          </tbody>
        </table>
        <p>
          The log has 138 rows. It gives start times for 123 issue runs and one shared leader.
          The 14 rows without timestamps cover 12 relief runs and two relay notes.
        </p>
        <p>
          Two of the 28 decisions show how I got involved in #867. At 05:14:15 the relief session set aside
          a question about who should shut down feeds (D013). At 12:06:54 it recorded
          my answer (D016): let fewer sessions hibernate.
        </p>
      </details>
    </figcaption>
  </figure>
</template>

<style scoped>
.handoff {
  --store: #df115d;
  --workspace: #008259;
  --hibernation: #b87500;
  background: var(--vp-c-bg-alt);
  padding-bottom: 40px;
}
.dark .handoff {
  --store: #ff659c;
  --workspace: #29daa0;
  --hibernation: #ffc43d;
}
.map { overflow: hidden; }
.route {
  display: block;
  width: var(--home-width);
  margin: auto;
  overflow: visible;
}
.route text {
  fill: currentColor;
  text-anchor: middle;
  font-size: 17px;
  font-weight: 550;
  letter-spacing: -.02em;
}
.route .transfer { font-size: 19px; font-weight: 700; }
.route .issue { text-anchor: start; font-size: 18px; font-weight: 700; }
.route .desc { text-anchor: start; font-size: 16px; fill: var(--vp-c-text-2); font-weight: 450; }
.tracks { fill: none; stroke-width: 15; }
.station { stroke: currentColor; stroke-width: 4.5; fill: var(--vp-c-bg); }
.mobile { display: none; }
.story {
  display: grid;
  grid-template-columns: 30% 1fr 1fr;
  gap: 18px 4%;
  padding-top: 30px;
  border-top: 1px solid var(--vp-c-divider);
}
summary {
  margin-top: 16px;
  width: fit-content;
  cursor: pointer;
  font-weight: 650;
  color: var(--vp-c-brand-1);
}
summary:hover { color: var(--vp-c-brand-2); }
table {
  width: 100%;
  border-collapse: collapse;
  font-variant-numeric: tabular-nums;
  font-size: 16px;
  text-align: left;
}
caption { text-align: left; color: var(--vp-c-text-2); margin-block: 24px 12px; }
th, td { padding: 9px 0; border-bottom: 1px solid var(--vp-c-divider); }
thead th { border-bottom-color: currentColor; }
tbody th { font-weight: 500; }
details p { margin-top: 16px; max-width: 70ch; }

@media (min-width: 1060px) {
  figcaption { position: relative; }
  .story { min-height: 10.5em; }
  summary { position: absolute; top: 7.5em; margin: 0; }
}
@media (max-width: 1059px) {
  .story { grid-template-columns: 1fr 1fr; }
  .desktop text, .desktop .desc { font-size: 20px; }
  .desktop .transfer, .desktop .issue { font-size: 21px; }
}
@media (max-width: 840px) {
  .desktop { display: none; }
  .mobile { display: block; max-width: 425px; }
  .route text, .route .issue, .route .transfer { font-size: 14px; }
  .tracks { stroke-width: 9; }
  .station { stroke-width: 3; }
  .story { display: flex; flex-direction: column; padding-top: 22px; }
  table { font-size: clamp(13px, 3.8vw, 16px); }
}
</style>
