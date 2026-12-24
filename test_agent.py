import unittest,json
from pathlib import Path
from agent import snapshot,rule,triage,model
class AgentTests(unittest.TestCase):
 def setUp(self):
  self.data=snapshot(json.loads(Path('results/method-method-100-0.json').read_text()))
 def test_rules(self):
  self.assertEqual(triage(self.data,rule)['label'],'method')
 def test_unsafe(self):
  for action in [{'tool':'shell'},{'tool':'overview'},{'label':'healthy','evidence':[]},{'tool':'replicas','command':'drop'},None]:
   self.assertFalse(triage(self.data,lambda _:action)['validated'])
 def test_false(self):
  def wrong(s):
   if len(s)<2:return rule(s)
   return dict(label='node',evidence=list(s))
  self.assertFalse(triage(self.data,wrong)['validated'])
 def test_timeout(self):
  def fail(s):raise TimeoutError()
  self.assertFalse(triage(self.data,fail)['validated'])
